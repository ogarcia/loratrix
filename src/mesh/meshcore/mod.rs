//! MeshCore backend.
//!
//! Two things about this protocol shape the code below.
//!
//! A **channel** message carries no sender identity at all: only the channel
//! index, a timestamp and the text. Every client makes up for that by writing
//! the name into the text itself, as `NAME: MESSAGE`, so that is where the
//! identity is recovered from — see [`split_sender`]. A **direct** message does
//! carry identity, as the first six bytes of the sender's public key, which is
//! resolved against the contact list the companion radio keeps.
//!
//! The same convention carries what the protocol has no field for. A reply
//! names the person being answered, `@[NAME] like this`, and a reaction names
//! the message by a fingerprint of its text — see [`mc1`].
//!
//! Delivery is pull-based. The radio says there are messages waiting and the
//! host asks for them one at a time until the queue is empty. Anything queued
//! from before we connected is drained the same way at startup, because that
//! announcement has already been and gone.
//!
//! The protocol itself is spoken by three modules under this one: [`protocol`]
//! reads and writes the frames, [`client`] keeps the answers to a command apart
//! from what the radio pushes on its own, and [`raw`] reads the packets it
//! reports overhearing.

use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex as SyncMutex, RwLock as SyncRwLock};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use tokio::net::TcpStream;
use tokio::sync::{Mutex, RwLock, mpsc, oneshot};
use tokio::time::{Instant, sleep, sleep_until};
use tracing::{debug, info, trace, warn};

mod client;
mod mc1;
mod protocol;
mod raw;

use client::{CONTACTS_TIMEOUT, Client};
use protocol::{Response, SelfInfo, command};
use raw::RawPacket;

use crate::config::{NetworkConfig, NetworkKind, Transport};
use crate::mesh::{
    Broadcast, Delivery, IncomingMesh, MeshBackend, MeshKind, MessageRef, NetworkId, Origin,
    PeerId, Reaction, RelayWatch, Sender,
};

/// Conservative text budget. MeshCore does not expose a payload constant the way
/// Meshtastic's protobufs do, so this is a floor picked to be safe rather than a
/// figure read from the protocol. Worth measuring against real firmware before
/// raising it.
const MAX_TEXT_LEN: usize = 160;

/// No firmware-documented floor as with Meshtastic; kept equal for now so a
/// bridged room paces both meshes the same way. Also worth measuring.
const MIN_SEND_INTERVAL: Duration = Duration::from_secs(2);

/// Reconnection backoff, doubling from the first to the second.
const RECONNECT_DELAY_MIN: Duration = Duration::from_secs(1);
const RECONNECT_DELAY_MAX: Duration = Duration::from_secs(60);

/// How often the contact list may be re-read while chasing an unknown sender.
/// Reading it is one round trip that returns every contact the radio knows — 350
/// of them on the mesh this was written against — so a stranger sending several
/// messages must not cost one fetch each.
const NAME_REFRESH_COOLDOWN: Duration = Duration::from_secs(60);

/// How long to listen for repeaters after broadcasting, before deciding what
/// was heard. A repeater passes a message on within a second or two; well past
/// that and what arrives is somebody else's traffic.
const RELAY_WATCH: Duration = Duration::from_secs(12);

/// What the radio is told it is talking to. The firmware only prints it ("App
/// %s connected"), and that is exactly the place where it should say who is
/// really connected.
const APP_NAME: &str = "loratrix";

/// A broadcast of ours, and the echoes heard while its watch is open.
///
/// The echoes are grouped by payload fingerprint because that is what stays the
/// same as a message is passed along: repeaters dedupe a flood by hashing the
/// payload with the path excluded, so the path grows while those bytes do not.
///
/// Which message is ours cannot be asked of the radio — nothing in the protocol
/// names a broadcast — so it is inferred, and only where the inference is safe:
/// exactly one message heard being repeated during the watch. Two, and either
/// could be ours; none, and nobody repeated it.
#[derive(Default)]
struct RelayEchoes {
    /// Payload fingerprint -> the repeaters seen carrying it.
    heard: HashMap<u64, HashSet<Vec<u8>>>,
    /// Whether another broadcast of ours shared the air with this one. Two
    /// messages in flight and one echo heard is an echo that belongs to either,
    /// so neither watch may claim it.
    overlapped: bool,
}

/// How a MeshCore client marks a reply. The protocol has no field for it, so the
/// convention is the same one that carries the sender's name: it goes in the
/// text, at the head of the answer.
///
/// ```text
/// ALICE: Hola a todos
/// BOB: @[ALICE] Hola Alice
/// ```
const REPLY_OPEN: &str = "@[";

/// Longest thing we will believe is a name. The advertised names on the mesh this
/// was written against run to about twenty five characters; well past that and
/// the colon was punctuation rather than a separator.
const MAX_PARSED_NAME: usize = 32;

/// Split the `NAME: MESSAGE` that a MeshCore client puts on the wire.
///
/// The protocol gives a channel message no sender, so clients prepend the name to
/// the text. Recovering it is what lets a MeshCore channel read the same as a
/// Meshtastic one once it reaches Matrix, rather than carrying a name the relay
/// has to pretend not to know.
///
/// The separator is the **first** `": "`, because that is the one the client
/// wrote: whatever the sender typed, colons and all, comes after it. A
/// colon-space rather than a bare colon keeps a URL from being read as a name.
/// When the shape does not hold — a client that prepends nothing — this gives up
/// rather than guessing, and the text is passed through whole.
fn split_sender(text: &str) -> Option<(&str, &str)> {
    let (name, body) = text.split_once(": ")?;
    if name.is_empty() || body.is_empty() || name.len() > MAX_PARSED_NAME || name.contains('\n') {
        return None;
    }
    Some((name, body))
}

/// What a watch heard, and whether it can be believed.
///
/// One message repeated while the watch was open is taken to be ours. Two means
/// the air was busy and either could have been, which is reported as no answer
/// rather than as a guess; see [`RelayWatch::heard`].
fn verdict(
    watching: &SyncMutex<HashMap<u64, RelayEchoes>>,
    id: u64,
    network: &str,
) -> Option<usize> {
    let echoes = match watching.lock() {
        Ok(mut watching) => watching.remove(&id)?,
        Err(_) => {
            warn!(network = %network, "the relay watch lock is poisoned");
            return None;
        }
    };

    if echoes.overlapped {
        debug!(
            network = %network,
            "another broadcast shared the air; cannot tell which echo was ours"
        );
        return None;
    }

    match echoes.heard.len() {
        0 => Some(0),
        1 => echoes
            .heard
            .into_values()
            .next()
            .map(|carried| carried.len()),
        several => {
            debug!(
                network = %network,
                messages = several,
                "several messages were repeated at once; cannot tell which was ours"
            );
            None
        }
    }
}

/// The repeaters a packet has been through, as the hashes each one appended.
///
/// Written apart rather than as one run of hex, because the boundaries are the
/// point: `a3-7f` is two repeaters, and the hop size is the radio's to choose.
fn hops(packet: &RawPacket) -> String {
    packet
        .hops()
        .map(|hop| hop.iter().map(|byte| format!("{byte:02x}")).collect())
        .collect::<Vec<String>>()
        .join("-")
}

/// Why a channel reaction cannot go out: MC1 writes the reaction against the
/// name of whoever wrote the message, and without that name there is nothing
/// to write.
fn no_author(network: &str) -> String {
    format!("nobody to name in a reaction on {network}, so it stays in Matrix")
}

/// Now, as the protocol counts it: whole seconds since the epoch.
///
/// Saturating rather than panicking on a clock set before 1970, which would be
/// an odd thing for a radio to be plugged into but not a reason to stop
/// relaying.
fn now_secs() -> u32 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs() as u32)
}

/// A short name for an opaque payload, so the same packet can be recognized
/// each time a repeater passes it on.
///
/// A hash rather than the bytes: they are encrypted, they are most of the
/// packet, and nothing here needs to read them — only to tell one from another.
fn fingerprint(payload: &[u8]) -> String {
    format!("{:08x}", fingerprint_key(payload) as u32)
}

/// The same thing unformatted, for keying what was heard.
fn fingerprint_key(payload: &[u8]) -> u64 {
    let mut hasher = DefaultHasher::new();
    payload.hash(&mut hasher);
    hasher.finish()
}

/// Open a companion session, which is what `APP_START` is for: the radio
/// answers it with its own identity and radio settings, and says nothing at all
/// until it has been sent.
async fn appstart(client: &Client) -> Result<SelfInfo> {
    let answer = client
        .ask_one(command::app_start(APP_NAME), |answer| {
            matches!(answer, Response::SelfInfo(_))
        })
        .await
        .context("sending appstart")?;

    match answer {
        Response::SelfInfo(info) => Ok(info),
        other => bail!("the radio answered APP_START with {other:?}"),
    }
}

/// Where the companion radio is and how to reach it.
#[derive(Clone, Debug)]
enum Link {
    Tcp { host: String, port: u16 },
    Serial { port: String, baud: u32 },
}

impl Link {
    /// Open the link and hand it to a [`Client`], which from here on owns it.
    async fn connect(&self, network: &str) -> Result<(Client, mpsc::UnboundedReceiver<Response>)> {
        match self {
            Link::Tcp { host, port } => {
                let stream = TcpStream::connect((host.as_str(), *port))
                    .await
                    .with_context(|| format!("connecting to {self}"))?;
                // Every frame is small and the answer to it is waited for, so
                // Nagle has nothing to coalesce and only delay to add.
                if let Err(error) = stream.set_nodelay(true) {
                    debug!(network = %network, %error, "could not turn Nagle off");
                }
                Ok(Client::start(stream, network.to_owned()))
            }
            Link::Serial { port, baud } => {
                let stream = tokio_serial::SerialStream::open(&tokio_serial::new(port, *baud))
                    .with_context(|| format!("opening {self}"))?;
                Ok(Client::start(stream, network.to_owned()))
            }
        }
    }
}

impl std::fmt::Display for Link {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Link::Tcp { host, port } => write!(f, "{host}:{port}"),
            Link::Serial { port, baud } => write!(f, "{port}@{baud}"),
        }
    }
}

/// Whether the pump wants another connection or the relay is going away.
enum Outcome {
    Reconnect,
    Stop,
}

pub struct MeshCoreBackend {
    id: NetworkId,
    link: Link,
    /// Advertised names by public-key prefix. A mirror of the radio's contact
    /// list, kept because [`MeshBackend::resolve_name`] cannot await.
    names: SyncRwLock<HashMap<[u8; 6], String>>,
    /// The live client, replaced on every reconnect. Sends need it, and they can
    /// arrive while there is none. Shared rather than borrowed so that nothing
    /// holds the lock across a round trip to the radio.
    client: RwLock<Option<Arc<Client>>>,
    /// Earliest instant at which the next transmission may go out. Behind a
    /// mutex held across the wait, which is what serializes senders.
    next_send: Mutex<Option<Instant>>,
    /// When the contact list was last read, to keep [`NAME_REFRESH_COOLDOWN`].
    names_read_at: Mutex<Option<Instant>>,
    /// Direct messages waiting to be acknowledged, by the tag the radio said to
    /// expect. The acknowledgement arrives later, pushed on its own.
    awaiting_ack: SyncMutex<HashMap<[u8; 4], oneshot::Sender<bool>>>,
    /// Broadcasts whose repeaters we are still listening for, by watch id.
    /// Shared with the task that closes each watch when its time is up.
    watching: Arc<SyncMutex<HashMap<u64, RelayEchoes>>>,
    /// Hands out those ids. Only has to be unique among the open watches.
    next_watch: AtomicU64,
}

impl MeshCoreBackend {
    pub fn new(network: &NetworkConfig) -> Result<Self> {
        let link = match &network.transport {
            Transport::Tcp { host, .. } => Link::Tcp {
                host: host.clone(),
                port: network
                    .transport
                    .tcp_port(NetworkKind::Meshcore)
                    .expect("a TCP transport always resolves a port"),
            },
            Transport::Serial { port, baud } => Link::Serial {
                port: port.clone(),
                baud: *baud,
            },
            Transport::Ble { .. } => {
                if cfg!(feature = "ble") {
                    bail!(
                        "network {:?} uses a BLE transport, which is not implemented yet",
                        network.name
                    );
                }
                bail!(
                    "network {:?} uses a BLE transport, but this build lacks the `ble` feature",
                    network.name
                );
            }
        };

        Ok(Self {
            id: network.name.clone(),
            link,
            names: SyncRwLock::new(HashMap::new()),
            client: RwLock::new(None),
            next_send: Mutex::new(None),
            names_read_at: Mutex::new(None),
            awaiting_ack: SyncMutex::new(HashMap::new()),
            watching: Arc::new(SyncMutex::new(HashMap::new())),
            next_watch: AtomicU64::new(0),
        })
    }

    /// Anything that was in flight when the link went is not going to be
    /// acknowledged now. Dropping the waiters closes their channels, which tells
    /// whoever is waiting straight away rather than at the timeout.
    fn abandon_acks(&self) {
        if let Ok(mut waiting) = self.awaiting_ack.lock() {
            let abandoned = waiting.len();
            if abandoned > 0 {
                debug!(network = %self.id, abandoned, "direct messages left unacknowledged");
            }
            waiting.clear();
        }
    }

    /// Connect, then forward messages until the link drops.
    async fn pump(&self, tx: &mpsc::Sender<IncomingMesh>) -> Result<Outcome> {
        self.abandon_acks();
        let (client, mut pushes) = self.link.connect(&self.id).await?;
        let client = Arc::new(client);

        let info = appstart(&client).await?;
        info!(network = %self.id, link = %self.link, device = %info.name, "connected");

        self.load_names(&client).await;
        *self.client.write().await = Some(Arc::clone(&client));

        // Whatever arrived while we were not here. The radio announced it once,
        // and that announcement is gone, so nothing else will ask for these.
        let mut listening = self.drain(&client, tx).await;

        let outcome = loop {
            if !listening {
                break Outcome::Stop;
            }
            // The only notice a dropped link gives: the reading half ended and
            // took the channel with it.
            let Some(pushed) = pushes.recv().await else {
                warn!(network = %self.id, "the radio closed the link");
                break Outcome::Reconnect;
            };
            match pushed {
                Response::MessagesWaiting => listening = self.drain(&client, tx).await,
                other => {
                    if let Some(message) = self.convert(&other).await {
                        listening = tx.send(message).await.is_ok();
                    }
                }
            }
        };

        // Taken back before the link goes, so a send already waiting on the lock
        // finds nothing rather than a dead socket. Dropping the last reference
        // to the client is what closes the connection: its task owns the
        // stream, and a reconnect would otherwise leave one behind every time.
        drop(self.client.write().await.take());

        Ok(outcome)
    }

    /// Ask for whatever the radio is holding, one message at a time, until it
    /// says there is no more.
    ///
    /// Answers whether the relay is still listening: a closed channel is the
    /// program shutting down, and there is no point draining into it.
    async fn drain(&self, client: &Client, tx: &mpsc::Sender<IncomingMesh>) -> bool {
        for _ in 0..MAX_DRAIN {
            let answer = client
                .ask_one(command::sync_next_message(), |answer| {
                    matches!(
                        answer,
                        Response::NoMoreMessages
                            | Response::ContactMessage(_)
                            | Response::ChannelMessage(_)
                    )
                })
                .await;
            match answer {
                Ok(Response::NoMoreMessages) => return true,
                Ok(answer) => {
                    if let Some(message) = self.convert(&answer).await
                        && tx.send(message).await.is_err()
                    {
                        return false;
                    }
                }
                Err(error) => {
                    debug!(network = %self.id, "stopped draining the queue: {error:#}");
                    return true;
                }
            }
        }
        warn!(
            network = %self.id,
            MAX_DRAIN,
            "gave up draining the queue; it should not be this long"
        );
        true
    }

    /// Turn what the radio said into something the router understands, or
    /// nothing.
    async fn convert(&self, response: &Response) -> Option<IncomingMesh> {
        match response {
            // No sender on the wire, so it is dug out of the text, where the
            // sending client wrote it. What is left is the message as typed.
            Response::ChannelMessage(message) => {
                let (sender, text) = match split_sender(&message.text) {
                    Some((name, body)) => (
                        Some(Sender {
                            // A name and nothing else: the protocol gave no
                            // address to go with it, and inventing one would
                            // make it look resolvable.
                            id: None,
                            long_name: Some(name.to_owned()),
                            short_name: None,
                        }),
                        body.to_owned(),
                    ),
                    None => (None, message.text.clone()),
                };

                // A reaction is an ordinary message whose text follows a
                // convention, so it is only now, with the name taken off, that
                // one can be told from the other.
                if let Some(reaction) = mc1::parse_channel(&text) {
                    return Some(IncomingMesh {
                        network: self.id.clone(),
                        origin: Origin::Channel(message.channel),
                        sender,
                        text: reaction.emoji,
                        // Nothing answers or reacts to a reaction.
                        reference: None,
                        reaction_ref: None,
                        reacts_to: Some(MessageRef::Digest(reaction.about)),
                    });
                }

                Some(IncomingMesh {
                    network: self.id.clone(),
                    origin: Origin::Channel(message.channel),
                    // A reply here points at the person, because that is the only
                    // thing a MeshCore channel message says about itself. Which
                    // also means a message whose name we could not recover cannot
                    // be replied to at all.
                    reference: sender
                        .as_ref()
                        .and_then(|sender| sender.long_name.clone())
                        .map(MessageRef::Author),
                    // A reaction points at the message instead, and can do so
                    // whether or not the name came through: the fingerprint is
                    // taken over the wire text, which is what every other client
                    // has as well.
                    reaction_ref: Some(MessageRef::Digest(mc1::fingerprint(
                        mc1::body(&message.text),
                        message.timestamp,
                    ))),
                    sender,
                    text,
                    reacts_to: None,
                })
            }
            Response::ContactMessage(message) => {
                let prefix = message.prefix;
                let sender = Some(Sender {
                    id: Some(PeerId::KeyPrefix(prefix)),
                    long_name: self.name_of(&prefix).await,
                    short_name: None,
                });
                // No marker here: between two people there is nobody to name,
                // so a reaction is the emoji and the fingerprint alone.
                let (text, reacts_to, reaction_ref) = match mc1::parse_direct(&message.text) {
                    Some(reaction) => (
                        reaction.emoji,
                        Some(MessageRef::Digest(reaction.about)),
                        None,
                    ),
                    None => (
                        message.text.clone(),
                        None,
                        Some(MessageRef::Digest(mc1::fingerprint(
                            &message.text,
                            message.timestamp,
                        ))),
                    ),
                };
                Some(IncomingMesh {
                    network: self.id.clone(),
                    origin: Origin::Direct(PeerId::KeyPrefix(prefix)),
                    sender,
                    text,
                    // A direct message is a conversation of two, where naming
                    // what you answer says nothing the address does not.
                    reference: None,
                    reaction_ref,
                    reacts_to,
                })
            }
            // Every packet the radio hears, whoever it was for. Not relayed —
            // it is a diagnostic, and the only window this protocol gives onto
            // what is actually on the air.
            Response::RxLog { snr, rssi, raw } => {
                self.log_rf(*snr, *rssi, raw);
                None
            }
            // A direct message of ours reached the far node. The tag is the one
            // the radio told us to expect when it took the message.
            Response::Ack(tag) => {
                match self.awaiting_ack.lock() {
                    Ok(mut waiting) => match waiting.remove(tag) {
                        // Nobody left to tell is not a problem: the waiter timed
                        // out and moved on.
                        Some(waiter) => {
                            debug!(network = %self.id, "a direct message was acknowledged");
                            let _ = waiter.send(true);
                        }
                        None => {
                            trace!(network = %self.id, "an ack we were not waiting for");
                        }
                    },
                    Err(_) => warn!(network = %self.id, "the pending-ack lock is poisoned"),
                }
                None
            }
            // Somebody the radio had never heard advertise before. Cheaper than
            // the round trip [`name_of`] would otherwise make the first time
            // they say anything.
            Response::NewContact(contact) => {
                match self.names.write() {
                    Ok(mut names) => {
                        names.insert(contact.prefix(), contact.name.clone());
                    }
                    Err(_) => warn!(network = %self.id, "the name cache lock is poisoned"),
                }
                None
            }
            // Everything else the radio says. Logged with its contents rather
            // than merely counted, and on the diagnostic target, because what
            // this protocol reports and when is not written down anywhere and
            // the only way to find out is to watch it.
            other => {
                trace!(
                    target: "loratrix::rf",
                    network = %self.id,
                    response = ?other,
                    "unused"
                );
                None
            }
        }
    }

    /// Report a packet the radio overheard.
    ///
    /// MeshCore gives no account of what became of a message once it is sent: a
    /// channel broadcast is answered by nothing, and the radio reports only that
    /// it accepted it. This is the one way round that — the firmware pushes a
    /// record of *every* packet it hears, repeaters included, so a message of
    /// ours coming back retransmitted shows up here with the repeater that
    /// carried it appended to its path.
    ///
    /// Kept on a target of its own, `loratrix::rf`, because on a busy mesh it is
    /// a line per packet and nobody wants it by accident:
    ///
    /// ```sh
    /// RUST_LOG=loratrix=info,loratrix::rf=trace loratrix
    /// ```
    ///
    /// The payload of a message is encrypted and stays that way; `packet` is a
    /// fingerprint of those bytes, which is what makes the same packet
    /// recognizable across the hops that repeat it.
    fn log_rf(&self, snr: f32, rssi: i8, raw: &[u8]) {
        let Some(packet) = RawPacket::parse(raw) else {
            trace!(
                target: "loratrix::rf",
                network = %self.id,
                snr,
                rssi,
                bytes = raw.len(),
                "a packet too short to read"
            );
            return;
        };
        trace!(
            target: "loratrix::rf",
            network = %self.id,
            route = packet.route,
            payload = packet.payload_type,
            hops = packet.carried(),
            path = %hops(&packet),
            packet = %fingerprint(&packet.payload),
            snr,
            rssi,
            bytes = raw.len(),
            "rf"
        );
        self.note_echo(&packet);
    }

    /// Offer an overheard packet to every open relay watch.
    ///
    /// Only a channel message that has been through at least one repeater is of
    /// any interest: a packet straight from its sender has been repeated by
    /// nobody, and anything that is not a channel message cannot be ours.
    fn note_echo(&self, packet: &RawPacket) {
        if packet.payload_type != raw::PAYLOAD_GRP_TXT || packet.carried() == 0 {
            return;
        }
        let Ok(mut watching) = self.watching.lock() else {
            warn!(network = %self.id, "the relay watch lock is poisoned");
            return;
        };
        if watching.is_empty() {
            return;
        }

        let fingerprint = fingerprint_key(&packet.payload);
        for echoes in watching.values_mut() {
            let carried = echoes.heard.entry(fingerprint).or_default();
            for hop in packet.hops() {
                carried.insert(hop.to_vec());
            }
        }
    }

    /// Start listening for repeaters carrying what is about to go out, and
    /// answer once the listening is done.
    ///
    /// The waiting happens here rather than at the caller because the deadline
    /// is this protocol's business: how long a repeater takes to pass a message
    /// on is a fact about MeshCore, and nothing outside needs to hold it.
    fn watch_relays(&self) -> RelayWatch {
        let id = self.next_watch.fetch_add(1, Ordering::Relaxed);
        match self.watching.lock() {
            Ok(mut watching) => {
                // Anything already listening now shares the air with this, and
                // so does this with it. Marked both ways, because an echo
                // arriving from here on could belong to either.
                let crowded = !watching.is_empty();
                for other in watching.values_mut() {
                    other.overlapped = true;
                }
                watching.insert(
                    id,
                    RelayEchoes {
                        overlapped: crowded,
                        ..RelayEchoes::default()
                    },
                );
            }
            Err(_) => warn!(network = %self.id, "the relay watch lock is poisoned"),
        }

        let (answer, heard) = oneshot::channel();
        let watching = Arc::clone(&self.watching);
        let network = self.id.clone();
        tokio::spawn(async move {
            sleep(RELAY_WATCH).await;
            // Nobody left to tell is not a problem: the caller gave up, and the
            // entry is removed either way.
            let _ = answer.send(verdict(&watching, id, &network));
        });
        RelayWatch { heard }
    }

    /// Resolve a sender prefix to an advertised name.
    async fn name_of(&self, prefix: &[u8; 6]) -> Option<String> {
        if let Some(name) = self.resolve_name(&PeerId::KeyPrefix(*prefix)) {
            return Some(name);
        }

        // Someone we have not met since the list was read. Ask the radio again,
        // but not more often than the cooldown allows: a stranger may well send
        // more than one message, and the answer is every contact it knows.
        let client = self.client.read().await.clone()?;
        if !self.may_refresh_names().await {
            debug!(network = %self.id, "unknown sender, and the contact list was just read");
            return None;
        }
        debug!(network = %self.id, "unknown sender, refreshing contacts");
        self.load_names(&client).await;
        self.resolve_name(&PeerId::KeyPrefix(*prefix))
    }

    /// Whether enough time has passed to read the contact list again.
    async fn may_refresh_names(&self) -> bool {
        self.names_read_at
            .lock()
            .await
            .is_none_or(|previous| previous.elapsed() >= NAME_REFRESH_COOLDOWN)
    }

    /// Fetch the contact list and mirror the names for the synchronous lookup.
    ///
    /// One frame per contact, which on a busy mesh is hundreds of them, so it
    /// gets a deadline of its own rather than the one a command usually has.
    async fn load_names(&self, client: &Client) {
        let answers = match client
            .ask(
                command::get_contacts(0),
                |answer| matches!(answer, Response::ContactEnd(_)),
                CONTACTS_TIMEOUT,
            )
            .await
        {
            Ok(answers) => answers,
            Err(error) => {
                warn!(network = %self.id, "could not read the contact list: {error:#}");
                return;
            }
        };
        // A list that was refused is not an empty list, and replacing the
        // mirror with it would forget every name we have.
        if answers.iter().any(|a| matches!(a, Response::Error(_))) {
            warn!(network = %self.id, "the radio refused the contact list");
            return;
        }

        *self.names_read_at.lock().await = Some(Instant::now());

        let mirrored: HashMap<[u8; 6], String> = answers
            .iter()
            .filter_map(|answer| match answer {
                Response::Contact(contact) => Some((contact.prefix(), contact.name.clone())),
                _ => None,
            })
            .collect();
        debug!(network = %self.id, contacts = mirrored.len(), "contact list loaded");

        match self.names.write() {
            Ok(mut names) => *names = mirrored,
            Err(_) => warn!(network = %self.id, "the name cache lock is poisoned"),
        }
    }

    /// What a reaction from Matrix says and what it is about, refusing what
    /// this protocol has no way of writing.
    ///
    /// A fingerprint is the only thing that names a MeshCore message — a packet
    /// id names a Meshtastic one, and nothing at all means the message is older
    /// than this relay's memory of it. The emoji has to be one: anything else
    /// would reach the channel as `@[ALICE]lol` followed by eight characters,
    /// which no client reads as a reaction and every client shows as a line.
    fn reaction_parts<'a>(&self, reaction: &Reaction<'a>) -> Result<(&'a str, &'a str)> {
        let Some(MessageRef::Digest(about)) = reaction.about else {
            bail!(
                "nothing on {} for a reaction to name, so it stays in Matrix",
                self.id
            );
        };
        if !mc1::is_emoji(reaction.emoji) {
            bail!(
                "{:?} is not an emoji, and MeshCore would show it as a line of text",
                reaction.emoji
            );
        }
        Ok((reaction.emoji, about))
    }

    /// A reaction cannot be cut to fit the way a message can: the fingerprint
    /// is at the end of it, and a fingerprint with its tail missing names
    /// nothing. So an overlong one is refused instead, which takes a name long
    /// enough to be a sentence.
    fn check_fits(&self, text: &str) -> Result<()> {
        if text.len() > MAX_TEXT_LEN {
            bail!(
                "a reaction of {} B does not fit {MAX_TEXT_LEN} B on {}",
                text.len(),
                self.id
            );
        }
        Ok(())
    }

    /// Wait until this network's turn to transmit comes round.
    async fn pace(&self) {
        let mut next_send = self.next_send.lock().await;
        if let Some(at) = *next_send {
            sleep_until(at).await;
        }
        *next_send = Some(Instant::now() + MIN_SEND_INTERVAL);
    }

    /// The live client, or an error naming what is wrong. Handed over as a
    /// reference of its own, so that waiting for the radio to answer holds no
    /// lock on the backend.
    async fn connected(&self) -> Result<Arc<Client>> {
        match self.client.read().await.clone() {
            Some(client) => Ok(client),
            None => bail!("network {:?} is not connected", self.id),
        }
    }
}

/// Bound on a drain, so a radio that answers "one more" forever cannot keep the
/// backend from ever reaching its event loop.
const MAX_DRAIN: usize = 256;

/// How many channel slots to ask a radio about when listing what it is
/// subscribed to.
#[cfg(test)]
const MAX_CHANNELS: u8 = 8;

#[async_trait]
impl MeshBackend for MeshCoreBackend {
    fn id(&self) -> &str {
        &self.id
    }

    fn kind(&self) -> MeshKind {
        MeshKind::MeshCore
    }

    fn max_payload(&self) -> usize {
        MAX_TEXT_LEN
    }

    fn min_send_interval(&self) -> Duration {
        MIN_SEND_INTERVAL
    }

    async fn run(&self, tx: mpsc::Sender<IncomingMesh>) -> Result<()> {
        let mut delay = RECONNECT_DELAY_MIN;

        loop {
            match self.pump(&tx).await {
                Ok(Outcome::Stop) => return Ok(()),
                Ok(Outcome::Reconnect) => delay = RECONNECT_DELAY_MIN,
                Err(error) => {
                    warn!(
                        network = %self.id,
                        link = %self.link,
                        "{error:#}; retrying in {delay:?}"
                    );
                    sleep(delay).await;
                    delay = (delay * 2).min(RECONNECT_DELAY_MAX);
                    continue;
                }
            }
            sleep(delay).await;
        }
    }

    fn reply_marker(&self, to: &MessageRef) -> Option<String> {
        match to {
            MessageRef::Author(name) => Some(format!("{REPLY_OPEN}{name}] ")),
            // Neither of these is something a reply can name: a fingerprint
            // says which message without saying whose, and MeshCore's marker
            // wants the person. Nothing is written and the message goes out as
            // an ordinary one.
            MessageRef::Packet(_) | MessageRef::Digest(_) => None,
        }
    }

    /// `reply_to` is not read here, and does not need to be: on MeshCore the
    /// marker is part of the text, so the router has already written it in — see
    /// [`MeshBackend::reply_marker`]. Doing it at this end would add bytes to a
    /// payload that has already been measured and cut to fit.
    async fn send_channel(
        &self,
        channel: u8,
        text: &str,
        _reply_to: Option<MessageRef>,
    ) -> Result<Broadcast> {
        let client = self.connected().await?;
        self.pace().await;
        // Opened before the message goes out, because a repeater is quick and
        // an echo arriving before we were listening is an echo missed.
        let relays = self.watch_relays();
        // Stamped here rather than left to the radio, because the fingerprint
        // every other client will take of this message is over the text and
        // this number, and one we did not see is one we cannot recognize a
        // reaction to.
        let stamped = now_secs();
        client
            .ask_one(
                command::send_channel_text(channel, stamped, text),
                |answer| matches!(answer, Response::Ok | Response::MessageSent { .. }),
            )
            .await
            .with_context(|| format!("sending on {} channel {channel}", self.id))?;

        // What a reply to this would have to name, read back out of the text the
        // same way a received message is read. Whatever the prefix template put
        // there is what other clients will show as the sender, so it is also what
        // they will answer.
        Ok(Broadcast {
            reference: split_sender(text).map(|(name, _)| MessageRef::Author(name.to_owned())),
            reaction_ref: Some(MessageRef::Digest(mc1::fingerprint(
                mc1::body(text),
                stamped,
            ))),
            relays: Some(relays),
        })
    }

    async fn send_direct(&self, peer: &PeerId, text: &str) -> Result<Delivery> {
        let PeerId::KeyPrefix(prefix) = peer else {
            bail!("{peer} is not a MeshCore address");
        };
        let client = self.connected().await?;
        self.pace().await;
        let stamped = now_secs();
        let sent = client
            .ask_one(command::send_text(prefix, stamped, text), |answer| {
                matches!(answer, Response::MessageSent { .. })
            })
            .await
            .with_context(|| format!("sending a direct message on {}", self.id))?;
        let Response::MessageSent { tag, timeout_ms } = sent else {
            bail!("the radio did not say it had taken the message");
        };

        // The radio says which tag to expect and how long it is worth waiting,
        // so neither has to be guessed at. Registered after the send, because a
        // send that failed leaves nothing to acknowledge.
        let (tx, ack) = oneshot::channel();
        match self.awaiting_ack.lock() {
            Ok(mut waiting) => {
                waiting.insert(tag, tx);
            }
            Err(_) => warn!(network = %self.id, "the pending-ack lock is poisoned"),
        }
        Ok(Delivery {
            // The same fingerprint the far end will compute from what it
            // received, which is what a reaction to it will name.
            reaction_ref: Some(MessageRef::Digest(mc1::fingerprint(text, stamped))),
            ack,
            within: Duration::from_millis(u64::from(timeout_ms)),
        })
    }

    /// A reaction is an ordinary channel message whose text follows the MC1
    /// convention, so this goes out exactly like one — prefix included, since
    /// the prefix is how every client on the channel will know who reacted.
    ///
    /// The fingerprint is the message's own, not this one's, so the timestamp
    /// stamped here is of no consequence beyond being a timestamp.
    async fn react_channel(&self, channel: u8, reaction: &Reaction<'_>) -> Result<()> {
        let (emoji, about) = self.reaction_parts(reaction)?;
        let Some(MessageRef::Author(author)) = reaction.reply_to else {
            bail!("{}", no_author(&self.id));
        };
        let text = format!(
            "{}{}",
            reaction.prefix,
            mc1::render_channel(author, emoji, about)
        );
        self.check_fits(&text)?;

        let client = self.connected().await?;
        self.pace().await;
        client
            .ask_one(
                command::send_channel_text(channel, now_secs(), &text),
                |answer| matches!(answer, Response::Ok | Response::MessageSent { .. }),
            )
            .await
            .with_context(|| format!("reacting on {} channel {channel}", self.id))?;
        Ok(())
    }

    /// And the same within a direct message, where the convention drops the
    /// marker — and the prefix with it: anything in front of the emoji makes
    /// the far client read a line of text rather than a reaction, and in a
    /// conversation of two there is nobody it could name anyway.
    async fn react_direct(&self, peer: &PeerId, reaction: &Reaction<'_>) -> Result<()> {
        let PeerId::KeyPrefix(prefix) = peer else {
            bail!("{peer} is not a MeshCore address");
        };
        let (emoji, about) = self.reaction_parts(reaction)?;
        let text = mc1::render_direct(emoji, about);
        self.check_fits(&text)?;

        let client = self.connected().await?;
        self.pace().await;
        // No acknowledgement is waited on: there is nothing to report about an
        // annotation, and the tag would be registered for a reader that never
        // comes.
        client
            .ask_one(command::send_text(prefix, now_secs(), &text), |answer| {
                matches!(answer, Response::MessageSent { .. })
            })
            .await
            .with_context(|| format!("reacting in a direct message on {}", self.id))?;
        Ok(())
    }

    fn resolve_name(&self, peer: &PeerId) -> Option<String> {
        let PeerId::KeyPrefix(prefix) = peer else {
            return None;
        };
        self.names.read().ok()?.get(prefix).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use protocol::{ChannelMessage, ContactMessage};

    fn network(transport: Transport) -> NetworkConfig {
        NetworkConfig {
            name: "mc".to_owned(),
            kind: NetworkKind::Meshcore,
            transport,
        }
    }

    fn backend(transport: Transport) -> MeshCoreBackend {
        MeshCoreBackend::new(&network(transport)).expect("valid transport")
    }

    fn offline() -> MeshCoreBackend {
        backend(Transport::Tcp {
            host: "radio".to_owned(),
            port: None,
        })
    }

    /// The radio logs the name of whatever connects to it, and what it should
    /// log is us.
    #[test]
    fn the_handshake_names_this_relay() {
        let frame = command::app_start(APP_NAME);

        assert_eq!(frame[0], 0x01, "APP_START");
        assert_eq!(&frame[1..8], &[0; 7], "reserved");
        assert_eq!(&frame[8..], b"loratrix");
    }

    /// The repeater hashes are what say how far a packet has travelled, so the
    /// boundaries between them have to survive being printed.
    #[test]
    fn hops_are_printed_one_repeater_at_a_time() {
        let packet = |size: u8, path: Vec<u8>| RawPacket {
            route: 1,
            payload_type: raw::PAYLOAD_GRP_TXT,
            path_len: (u8::try_from(path.len()).unwrap_or(0) / size) | ((size - 1) << 6),
            path,
            payload: vec![0xff],
        };

        assert_eq!(hops(&packet(1, vec![0xa3, 0x7f])), "a3-7f");
        assert_eq!(
            hops(&packet(2, vec![0xa3, 0x7f, 0x01, 0x02])),
            "a37f-0102",
            "a two-byte hash is one repeater, not two"
        );
        assert_eq!(hops(&packet(1, Vec::new())), "", "straight from the sender");
    }

    /// What makes a retransmission recognizable as the same packet: the payload
    /// is encrypted and unchanged, only the path grows.
    #[test]
    fn the_same_payload_keeps_its_fingerprint() {
        let payload = b"an encrypted channel message".to_vec();
        assert_eq!(fingerprint(&payload), fingerprint(&payload.clone()));
        assert_ne!(fingerprint(&payload), fingerprint(b"something else"));
        assert_eq!(
            fingerprint(&payload).len(),
            8,
            "short enough to read in a log"
        );
    }

    /// Heard, logged, and not relayed: it is somebody else's traffic, or our own
    /// coming back, and neither is a message for Matrix.
    #[tokio::test]
    async fn an_overheard_packet_is_not_a_message() {
        let relayed = offline()
            .convert(&Response::RxLog {
                snr: 10.5,
                rssi: -80,
                raw: vec![1, 2, 3],
            })
            .await;

        assert!(relayed.is_none());
    }

    /// A packet on the air, laid out the way the radio reports one: the header
    /// with the route and what it carries, the path length with the width of
    /// each hash in its top two bits, the hops, and the sealed payload.
    fn air(payload_type: u8, payload: &[u8], hops: &[&[u8]], hash_size: u8) -> Response {
        // Route 1 floods without the region codes, so the path starts here.
        let mut raw = vec![(payload_type << 2) | 1];
        raw.push(u8::try_from(hops.len()).unwrap_or(0) | ((hash_size - 1) << 6));
        raw.extend(hops.concat());
        raw.extend_from_slice(payload);
        Response::RxLog {
            snr: 11.0,
            rssi: -90,
            raw,
        }
    }

    /// An overheard channel packet, which is the only kind that could be ours.
    fn overheard(payload: &[u8], hops: &[&[u8]], hash_size: u8) -> Response {
        air(raw::PAYLOAD_GRP_TXT, payload, hops, hash_size)
    }

    /// Hand the backend a packet the way the pump does.
    async fn overhear(backend: &MeshCoreBackend, packet: Response) {
        assert!(
            backend.convert(&packet).await.is_none(),
            "an overheard packet is never relayed"
        );
    }

    /// What a watch answers, with the clock wound forward so the listening
    /// window does not have to be waited out.
    async fn heard(watch: RelayWatch) -> Option<usize> {
        watch.heard.await.expect("the watch always answers")
    }

    /// Wind the clock forward so a listening window does not have to be waited
    /// out. Once per test: freezing an already frozen clock is an error.
    fn no_waiting() {
        tokio::time::pause();
    }

    /// The whole point: our message comes back carried by a repeater, and that
    /// repeater is what the watch counts.
    #[tokio::test]
    async fn a_repeated_broadcast_counts_its_repeaters() {
        no_waiting();
        let backend = offline();
        let watch = backend.watch_relays();

        // The same message heard twice, from two different repeaters.
        overhear(&backend, overheard(b"encrypted", &[&[0x1e, 0x35]], 2)).await;
        overhear(&backend, overheard(b"encrypted", &[&[0xa3, 0x01]], 2)).await;

        assert_eq!(heard(watch).await, Some(2));
    }

    /// One repeater heard twice is still one repeater.
    #[tokio::test]
    async fn the_same_repeater_twice_is_counted_once() {
        no_waiting();
        let backend = offline();
        let watch = backend.watch_relays();

        overhear(&backend, overheard(b"encrypted", &[&[0x1e, 0x35]], 2)).await;
        overhear(&backend, overheard(b"encrypted", &[&[0x1e, 0x35]], 2)).await;

        assert_eq!(heard(watch).await, Some(1));
    }

    /// Nothing repeated it, which is a count rather than an absence of one.
    #[tokio::test]
    async fn a_broadcast_nobody_carried_is_zero_not_unknown() {
        no_waiting();
        let backend = offline();
        let watch = backend.watch_relays();

        assert_eq!(heard(watch).await, Some(0));
    }

    /// Two messages being repeated at once, and no way to tell which was ours.
    /// Reported as no answer rather than as a number picked between them.
    #[tokio::test]
    async fn two_messages_at_once_cannot_be_told_apart() {
        no_waiting();
        let backend = offline();
        let watch = backend.watch_relays();

        overhear(&backend, overheard(b"ours, probably", &[&[0x1e, 0x35]], 2)).await;
        overhear(&backend, overheard(b"somebody else's", &[&[0xa3, 0x01]], 2)).await;

        assert_eq!(heard(watch).await, None);
    }

    /// A packet straight from its sender has been through no repeater, so it
    /// says nothing about ours having travelled.
    #[tokio::test]
    async fn a_packet_that_was_never_repeated_is_not_an_echo() {
        no_waiting();
        let backend = offline();
        let watch = backend.watch_relays();

        overhear(&backend, overheard(b"straight from the sender", &[], 1)).await;

        assert_eq!(heard(watch).await, Some(0));
    }

    /// Only channel messages can be ours; a repeated advert is somebody saying
    /// who they are.
    #[tokio::test]
    async fn other_traffic_is_not_mistaken_for_our_message() {
        no_waiting();
        let backend = offline();
        let watch = backend.watch_relays();

        // Payload type 4 is an advertisement.
        overhear(&backend, air(0x04, b"an advert", &[&[0x1e, 0x35]], 2)).await;

        assert_eq!(heard(watch).await, Some(0));
    }

    /// Two broadcasts in flight at once: an echo arriving then belongs to
    /// either, so neither watch may claim it. Better no answer than two
    /// messages claiming the same repeater.
    #[tokio::test]
    async fn overlapping_watches_do_not_claim_each_other_echoes() {
        no_waiting();
        let backend = offline();
        let first = backend.watch_relays();
        overhear(&backend, overheard(b"the first", &[&[0x1e, 0x35]], 2)).await;

        let second = backend.watch_relays();
        overhear(&backend, overheard(b"the second", &[&[0xa3, 0x01]], 2)).await;

        assert_eq!(
            heard(first).await,
            None,
            "the first watch saw both and cannot choose"
        );
        assert_eq!(heard(second).await, None);
    }

    /// A watch that has answered leaves nothing behind. Reading it twice is not
    /// expressible — the answer is taken by value — so what is left to check is
    /// that the backend is not accumulating them.
    #[tokio::test]
    async fn a_watch_that_has_answered_is_forgotten() {
        no_waiting();
        let backend = offline();
        let watch = backend.watch_relays();
        assert_eq!(
            backend.watching.lock().expect("a fresh lock").len(),
            1,
            "open while it listens"
        );

        assert_eq!(heard(watch).await, Some(0));
        assert!(
            backend.watching.lock().expect("a fresh lock").is_empty(),
            "and gone once it has answered"
        );
    }

    #[test]
    fn resolves_the_default_tcp_port() {
        let backend = backend(Transport::Tcp {
            host: "192.168.1.161".to_owned(),
            port: None,
        });
        assert_eq!(backend.link.to_string(), "192.168.1.161:5000");
    }

    #[test]
    fn honours_an_explicit_tcp_port() {
        let backend = backend(Transport::Tcp {
            host: "radio".to_owned(),
            port: Some(5001),
        });
        assert_eq!(backend.link.to_string(), "radio:5001");
    }

    #[test]
    fn describes_a_serial_link() {
        let backend = backend(Transport::Serial {
            port: "/dev/ttyACM0".to_owned(),
            baud: 115_200,
        });
        assert_eq!(backend.link.to_string(), "/dev/ttyACM0@115200");
    }

    #[test]
    fn resolves_a_mirrored_contact_name() {
        let backend = offline();

        let prefix = [1, 2, 3, 4, 5, 6];
        backend
            .names
            .write()
            .expect("uncontended")
            .insert(prefix, "Alice".to_owned());

        assert_eq!(
            backend.resolve_name(&PeerId::KeyPrefix(prefix)),
            Some("Alice".to_owned())
        );
        assert_eq!(backend.resolve_name(&PeerId::KeyPrefix([9; 6])), None);
        assert_eq!(backend.resolve_name(&PeerId::Node(1)), None);
    }

    /// A contact the radio meets while we are connected is learned from the
    /// announcement, which saves asking for all of them the first time they
    /// say something.
    #[tokio::test]
    async fn a_new_contact_is_remembered_as_it_arrives() {
        let backend = offline();
        let contact = protocol::Contact {
            public_key: [0xab; 32],
            name: "Faro".to_owned(),
        };

        assert!(
            backend
                .convert(&Response::NewContact(contact))
                .await
                .is_none(),
            "meeting somebody is not a message"
        );
        assert_eq!(
            backend.resolve_name(&PeerId::KeyPrefix([0xab; 6])),
            Some("Faro".to_owned())
        );
    }

    #[tokio::test]
    async fn refuses_to_send_while_disconnected() {
        let backend = offline();

        let error = backend
            .send_channel(0, "hola", None)
            .await
            .expect_err("sending without a link must fail");
        assert!(error.to_string().contains("not connected"), "{error}");
    }

    #[tokio::test]
    async fn refuses_a_direct_message_to_a_meshtastic_address() {
        let backend = offline();

        let error = backend
            .send_direct(&PeerId::Node(7), "hola")
            .await
            .expect_err("a node number is not a MeshCore address");
        assert!(
            error.to_string().contains("not a MeshCore address"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn paces_transmissions() {
        let backend = offline();

        // The first goes out at once and sets the floor for the next.
        tokio::time::pause();
        let started = Instant::now();
        backend.pace().await;
        assert_eq!(started.elapsed(), Duration::ZERO);

        backend.pace().await;
        assert!(
            started.elapsed() >= MIN_SEND_INTERVAL,
            "the second wait must respect the interval, waited {:?}",
            started.elapsed()
        );
    }

    #[test]
    #[cfg(not(feature = "ble"))]
    fn rejects_ble_without_the_feature() {
        let error = MeshCoreBackend::new(&network(Transport::Ble {
            address: "AA:BB:CC:DD:EE:FF".to_owned(),
        }))
        .err()
        .expect("BLE must be refused in a build without the feature");
        assert!(error.to_string().contains("`ble` feature"), "{error}");
    }

    #[test]
    #[cfg(feature = "ble")]
    fn rejects_ble_as_unimplemented() {
        let error = MeshCoreBackend::new(&network(Transport::Ble {
            address: "AA:BB:CC:DD:EE:FF".to_owned(),
        }))
        .err()
        .expect("BLE is not implemented yet");
        assert!(error.to_string().contains("not implemented yet"), "{error}");
    }

    /// A radio accepts one connection at a time, so there is no way to send this
    /// backend a message from a phone while it is attached, and catching real
    /// traffic is a matter of waiting for a stranger. The messages are therefore
    /// built here exactly as the radio sends them, which tests the part that is
    /// ours: turning what the protocol says into what the router reads.
    fn channel_event(channel: u8, text: &str) -> Response {
        Response::ChannelMessage(ChannelMessage {
            channel,
            text_type: 0,
            timestamp: 1_770_000_000,
            text: text.to_owned(),
        })
    }

    fn direct_event(prefix: [u8; 6], text: &str) -> Response {
        Response::ContactMessage(ContactMessage {
            prefix,
            text_type: 0,
            timestamp: 1_770_000_000,
            text: text.to_owned(),
        })
    }

    /// The fingerprint everybody on the channel can compute, which is the only
    /// thing a reaction has to point with.
    #[tokio::test]
    async fn a_channel_message_says_what_a_reaction_to_it_would_name() {
        let message = offline()
            .convert(&channel_event(0, "ALICE: hola a todos"))
            .await
            .expect("a message");

        // Over the body alone: the name the client prepended is not part of
        // what was said, and the other clients leave it out too.
        assert_eq!(
            message.reaction_ref,
            Some(MessageRef::Digest("tdrfsa84".to_owned()))
        );
        // A reply still names the person, as it always did.
        assert_eq!(
            message.reference,
            Some(MessageRef::Author("ALICE".to_owned()))
        );
    }

    /// Which is what arrives when somebody taps the emoji: a message like any
    /// other, carrying a convention.
    #[tokio::test]
    async fn a_channel_reaction_arrives_as_a_reaction() {
        let message = offline()
            .convert(&channel_event(0, "BOB: @[ALICE]😂\ntdrfsa84"))
            .await
            .expect("a reaction");

        assert_eq!(message.text, "😂");
        assert_eq!(
            message.reacts_to,
            Some(MessageRef::Digest("tdrfsa84".to_owned()))
        );
        assert_eq!(
            message.sender.and_then(|sender| sender.long_name),
            Some("BOB".to_owned()),
            "the reactor is named the way any sender is"
        );
        // Nothing replies to a reaction, and nothing reacts to one.
        assert_eq!(message.reference, None);
        assert_eq!(message.reaction_ref, None);
    }

    /// Between two people there is nobody to name, so the marker goes.
    #[tokio::test]
    async fn a_direct_reaction_arrives_as_a_reaction() {
        let message = offline()
            .convert(&direct_event([1, 2, 3, 4, 5, 6], "👍\nb45pc4ek"))
            .await
            .expect("a reaction");

        assert_eq!(message.text, "👍");
        assert_eq!(
            message.reacts_to,
            Some(MessageRef::Digest("b45pc4ek".to_owned()))
        );
    }

    /// A message that merely answers somebody, which is the shape a reaction is
    /// easiest to confuse with.
    #[tokio::test]
    async fn a_reply_is_not_a_reaction() {
        let message = offline()
            .convert(&channel_event(0, "BOB: @[ALICE] hola Alice"))
            .await
            .expect("a message");

        assert_eq!(message.reacts_to, None);
        assert_eq!(message.text, "@[ALICE] hola Alice");
    }

    /// Word for word what a radio on the Galicia channel actually sent us, in
    /// answer to a message from this relay.
    #[tokio::test]
    async fn a_channel_message_gives_up_its_sender() {
        let backend = offline();
        let message = backend
            .convert(&channel_event(
                1,
                "EA1HYZ 📟: @[Solo probando] hola buenos días",
            ))
            .await
            .expect("a channel message must be relayed");

        assert_eq!(message.network, "mc");
        assert_eq!(message.origin, Origin::Channel(1));
        assert_eq!(
            message.text, "@[Solo probando] hola buenos días",
            "the name is lifted out of the text, not left in it twice"
        );

        let sender = message.sender.expect("the name was there to be found");
        assert_eq!(sender.display_name(), Some("EA1HYZ 📟"));
        assert_eq!(
            sender.id, None,
            "a name is all the protocol gave; an address would be invented"
        );
    }

    #[tokio::test]
    async fn a_channel_message_without_the_convention_is_left_alone() {
        let backend = offline();
        let message = backend
            .convert(&channel_event(1, "bos dias a todos"))
            .await
            .expect("a channel message must be relayed");

        assert!(
            message.sender.is_none(),
            "with no name to find, claiming one would be a lie"
        );
        assert_eq!(message.text, "bos dias a todos");
    }

    #[test]
    fn splits_the_name_a_client_wrote_from_the_message_a_person_typed() {
        assert_eq!(
            split_sender("EA1HYZ 📟: @[Solo probando] hola"),
            Some(("EA1HYZ 📟", "@[Solo probando] hola"))
        );

        // The first colon-space is the client's; everything after it was typed,
        // colons and all.
        assert_eq!(
            split_sender("EA1HYZ: mira: esto"),
            Some(("EA1HYZ", "mira: esto"))
        );

        // Names on this mesh look like this, and they must survive.
        assert_eq!(
            split_sender("LI.CSC P.AMARELA G4/8/O: probando"),
            Some(("LI.CSC P.AMARELA G4/8/O", "probando"))
        );
    }

    #[test]
    fn refuses_to_read_a_name_that_is_not_there() {
        // A bare colon is not the separator, so a URL stays whole.
        assert_eq!(split_sender("http://example.org/x"), None);
        assert_eq!(split_sender("no separator here"), None);
        assert_eq!(split_sender(": no name"), None);
        assert_eq!(split_sender("no message: "), None);

        // Long enough that the colon was punctuation in a sentence rather than a
        // client writing its name.
        let sentence = format!("{}: y luego", "palabra ".repeat(6));
        assert_eq!(split_sender(&sentence), None);
    }

    #[tokio::test]
    async fn a_direct_message_arrives_with_its_sender_address() {
        let backend = offline();
        let prefix = [0xde, 0xad, 0xbe, 0xef, 0x00, 0x01];
        let message = backend
            .convert(&direct_event(prefix, "estas ahi?"))
            .await
            .expect("a direct message must be relayed");

        assert_eq!(message.origin, Origin::Direct(PeerId::KeyPrefix(prefix)));
        assert_eq!(message.text, "estas ahi?");

        // Identity is there even with no contact list to put a name to it, which
        // is what lets the router fall back to the address.
        let sender = message
            .sender
            .expect("a direct message identifies its sender");
        assert_eq!(sender.id, Some(PeerId::KeyPrefix(prefix)));
        assert_eq!(sender.display_name(), None);
    }

    #[tokio::test]
    async fn a_direct_message_carries_a_known_contact_name() {
        let backend = offline();
        let prefix = [1, 2, 3, 4, 5, 6];
        backend
            .names
            .write()
            .expect("uncontended")
            .insert(prefix, "Alice".to_owned());

        let message = backend
            .convert(&direct_event(prefix, "estas ahi?"))
            .await
            .expect("a direct message must be relayed");

        // The mirror answers without a radio to ask, which is the same path
        // resolve_name takes.
        assert_eq!(
            message.sender.and_then(|sender| sender.long_name),
            Some("Alice".to_owned())
        );
    }

    #[tokio::test]
    async fn everything_that_is_not_a_message_is_ignored() {
        let backend = offline();
        for response in [
            Response::Ok,
            Response::NoMoreMessages,
            Response::ContactEnd(0),
            Response::Other(0x80),
        ] {
            assert!(
                backend.convert(&response).await.is_none(),
                "{response:?} is not a message"
            );
        }
    }

    #[tokio::test]
    async fn the_contact_refresh_cooldown_holds() {
        let backend = offline();
        assert!(
            backend.may_refresh_names().await,
            "the first look must be allowed"
        );

        *backend.names_read_at.lock().await = Some(Instant::now());
        assert!(
            !backend.may_refresh_names().await,
            "a second stranger must not cost a second read of 350 contacts"
        );

        tokio::time::pause();
        tokio::time::advance(NAME_REFRESH_COOLDOWN).await;
        assert!(
            backend.may_refresh_names().await,
            "once the cooldown is out, asking again is fine"
        );
    }

    /// Where the hardware tests are to look for a radio, or nothing when there
    /// is none to hand.
    ///
    /// A MeshCore radio takes **one connection at a time**, so pointing this at
    /// a node something else is already attached to looks like a working
    /// handshake followed by the link dropping a second later. A splitter in
    /// front of the radio is what makes two clients possible.
    fn radio() -> Option<Transport> {
        let host = std::env::var_os("LORATRIX_MESHCORE_HOST")?;
        Some(Transport::Tcp {
            host: host.to_string_lossy().into_owned(),
            port: std::env::var("LORATRIX_MESHCORE_PORT")
                .ok()
                .and_then(|port| port.parse().ok()),
        })
    }

    /// Hardware in the loop, which is the only thing that can answer whether the
    /// handshake and the contact list actually work. Ignored by default because
    /// it needs a radio; point it at one and run it explicitly:
    ///
    /// ```sh
    /// LORATRIX_MESHCORE_HOST=192.168.1.10 LORATRIX_MESHCORE_PORT=5050 \
    ///     cargo test --all-features -- --ignored --nocapture meshcore
    /// ```
    ///
    /// It only listens. Nothing is transmitted, so running it costs no airtime.
    #[tokio::test]
    #[ignore = "needs a real MeshCore radio; set LORATRIX_MESHCORE_HOST"]
    async fn talks_to_a_real_meshcore_radio() {
        let Some(link) = radio() else {
            // Skipped rather than failed: running the ignored tests with only one
            // kind of radio to hand should not look like a broken relay.
            println!("LORATRIX_MESHCORE_HOST is unset, so there is no radio to talk to");
            return;
        };
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .try_init();
        let backend = backend(link);

        let (tx, mut rx) = mpsc::channel(16);
        let listener = tokio::spawn(async move {
            let mut seen = Vec::new();
            while let Some(message) = rx.recv().await {
                println!("received {message:?}");
                seen.push(message);
            }
            seen
        });

        // The pump runs until the link drops, so it is the timeout that ends the
        // test. Reaching it is the success case. Listen for longer with
        // LORATRIX_MESHCORE_LISTEN_SECS when the point is to catch real traffic
        // rather than just the handshake.
        let listen = std::env::var("LORATRIX_MESHCORE_LISTEN_SECS")
            .ok()
            .and_then(|secs| secs.parse().ok())
            .unwrap_or(20);
        println!("listening for {listen}s");
        let outcome = tokio::time::timeout(Duration::from_secs(listen), backend.pump(&tx)).await;
        match outcome {
            Err(_elapsed) => {}
            Ok(Ok(Outcome::Reconnect)) => panic!("the link dropped before the test was done"),
            Ok(Ok(Outcome::Stop)) => panic!("the receiving end went away"),
            Ok(Err(error)) => panic!("{error:#}"),
        }

        // A count and a taste of it: the mesh this was written against knows 350
        // contacts, and printing them all buries everything else.
        let names = backend.names.read().expect("uncontended").clone();
        let sample: Vec<&String> = names.values().take(5).collect();
        println!("{} contact(s), for example {sample:?}", names.len());

        drop(tx);
        let seen = listener.await.expect("the listener does not panic");
        println!("{} message(s) relayed while listening", seen.len());

        // The contact list is what proves the handshake got through: appstart has
        // to succeed before the radio answers anything, and an empty list is a
        // legitimate answer from a radio that has met nobody.
        assert!(
            backend.client.read().await.is_some(),
            "the backend should still hold a live client"
        );
    }

    /// The other half of the hardware check: that a message we hand over reaches
    /// the air. This one **transmits**, on a real mesh, where real people will
    /// read it, so it stays behind a second gate and does nothing at all unless
    /// told exactly what to say:
    ///
    /// ```sh
    /// LORATRIX_MESHCORE_HOST=192.168.1.10 \
    /// LORATRIX_MESHCORE_PORT=5050 \
    /// LORATRIX_MESHCORE_CHANNEL=Galicia \
    /// LORATRIX_MESHCORE_SEND="Hello folks" \
    ///     cargo test --all-features -- --ignored --nocapture sends_to
    /// ```
    ///
    /// Without `LORATRIX_MESHCORE_SEND` it lists the channels and stops, which is
    /// how to find out what the radio is subscribed to before saying anything on
    /// it. Reaching for the channel by name rather than by index is deliberate:
    /// an index is easy to get wrong and the mistake goes out over the air.
    #[tokio::test]
    #[ignore = "transmits on a real mesh; needs LORATRIX_MESHCORE_HOST and _SEND"]
    async fn sends_to_a_real_meshcore_radio() {
        let Some(link) = radio() else {
            // Skipped rather than failed: running the ignored tests with only one
            // kind of radio to hand should not look like a broken relay.
            println!("LORATRIX_MESHCORE_HOST is unset, so there is no radio to talk to");
            return;
        };
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .try_init();
        let backend = Arc::new(backend(link));

        let (tx, mut rx) = mpsc::channel(16);
        let listener = tokio::spawn(async move {
            let mut seen = Vec::new();
            while let Some(message) = rx.recv().await {
                println!("received {message:?}");
                seen.push(message);
            }
            seen
        });

        // The pump has to keep running throughout: it is what holds the link open
        // and what would show a reply arriving.
        let pumping = tokio::spawn({
            let backend = Arc::clone(&backend);
            async move { backend.pump(&tx).await }
        });

        // Wait for the handshake rather than guessing how long it takes.
        let mut waited = Duration::ZERO;
        while backend.client.read().await.is_none() {
            assert!(waited < Duration::from_secs(15), "the radio never came up");
            sleep(Duration::from_millis(200)).await;
            waited += Duration::from_millis(200);
        }

        let channels = {
            let client = backend.connected().await.expect("connected just above");
            let mut found = Vec::new();
            for index in 0..MAX_CHANNELS {
                let answer = client
                    .ask_one(command::get_channel(index), |answer| {
                        matches!(answer, Response::ChannelInfo { .. })
                    })
                    .await;
                match answer {
                    Ok(Response::ChannelInfo { name, .. }) if !name.is_empty() => {
                        found.push((index, name));
                    }
                    Ok(_) => {}
                    Err(error) => {
                        println!("channel {index} could not be read: {error}");
                        break;
                    }
                }
            }
            found
        };
        println!("channels: {channels:?}");

        let Ok(text) = std::env::var("LORATRIX_MESHCORE_SEND") else {
            println!("LORATRIX_MESHCORE_SEND is unset, so nothing was transmitted");
            pumping.abort();
            return;
        };
        let wanted = std::env::var("LORATRIX_MESHCORE_CHANNEL").unwrap_or_else(|_| "0".to_owned());
        let channel = channels
            .iter()
            .find(|(_, name)| name.eq_ignore_ascii_case(&wanted))
            .map(|(index, _)| *index)
            .unwrap_or_else(|| {
                panic!("no channel named {wanted:?} on this radio; it has {channels:?}")
            });

        println!("sending {text:?} on channel {channel} ({wanted})");
        backend
            .send_channel(channel, &text, None)
            .await
            .expect("the radio should accept the message");
        println!("the radio accepted it");

        // Long enough for somebody to answer, if anybody is going to.
        let listen = std::env::var("LORATRIX_MESHCORE_LISTEN_SECS")
            .ok()
            .and_then(|secs| secs.parse().ok())
            .unwrap_or(60);
        println!("listening {listen}s for a reply");
        sleep(Duration::from_secs(listen)).await;

        pumping.abort();
        let seen = listener.await.expect("the listener does not panic");
        println!("{} message(s) arrived afterwards", seen.len());
    }
}
