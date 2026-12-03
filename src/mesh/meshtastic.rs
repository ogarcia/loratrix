//! Meshtastic backend.
//!
//! The easier of the two protocols to read: a packet says who it is from, and the
//! radio hands over its whole node database on connecting, so a node number can
//! be turned into a name without guessing. What arrives is protobuf rather than
//! text, which means a packet has to be the right kind before it is a message at
//! all — anything that is not `TEXT_MESSAGE_APP` is somebody's telemetry, position
//! or routing traffic, and none of that belongs on Matrix.
//!
//! Whether a message is a broadcast or a direct one is a matter of who it is
//! addressed to, which is why the radio's own node number has to be learnt before
//! either can be told apart.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Mutex as SyncMutex, RwLock as SyncRwLock};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use meshtastic::Message as _;
use meshtastic::api::{ConnectedStreamApi, StreamApi};
use meshtastic::packet::PacketReceiver;
use meshtastic::protobufs;
use meshtastic::types::MeshChannel;
use meshtastic::utils;
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::time::{Instant, sleep, sleep_until};
use tracing::{debug, info, trace, warn};

use crate::config::{NetworkConfig, NetworkKind, Transport};
use crate::mesh::{
    Broadcast, Delivery, IncomingMesh, MeshBackend, MeshKind, MessageRef, NetworkId, Origin,
    PeerId, Reaction, Sender,
};

/// The alert marker Meshtastic sends inside the text itself.
///
/// A node with `canned_message.send_bell` set appends an ASCII BEL to every
/// predefined message it sends, and `detection_sensor.send_bell` does the same
/// for a sensor alarm. The receiving firmware looks for the byte in the payload
/// (`MeshService::isAlertPayload`) and sounds its buzzer or vibrates where
/// `external_notification.alert_bell*` asks it to — which is the whole point:
/// `alert_message` sounds for any message, and the bell is how one message says
/// "this one is worth a noise".
///
/// It is a control character in the middle of somebody's sentence, and nothing
/// outside that firmware does anything with it, so it is turned into something
/// a person can read instead. See [`rung`].
const BELL: char = '\u{7}';

/// What stands in for it once the text reaches somewhere with no buzzer.
const BELL_MARK: &str = "🔔";

/// Replace Meshtastic's in-band alert marker with a visible one.
///
/// Written at the end of the text by the sending radio, so it is lifted out of
/// wherever it sits and one mark is put at the end — a message is an alert or
/// it is not, and two bells in it do not make it twice as urgent.
fn rung(text: &str) -> String {
    if !text.contains(BELL) {
        return text.to_owned();
    }
    let said: String = text
        .chars()
        .filter(|character| *character != BELL)
        .collect();
    let said = said.trim_end();
    if said.is_empty() {
        return BELL_MARK.to_owned();
    }
    format!("{said} {BELL_MARK}")
}

/// Every node, rather than one of them. Meshtastic has no constant for it.
const BROADCAST_ADDR: u32 = 0xffff_ffff;

/// How many times a packet of ours may be repeated by other nodes. This has to be
/// set, and set to something other than zero, or the message is heard by immediate
/// neighbours and by nobody beyond them.
///
/// The firmware only fills the field in for us under one narrow condition:
///
/// ```text
/// if (src == RX_SRC_USER && p->want_ack && p->hop_limit == 0)
///     p->hop_limit = Default::getConfiguredOrDefaultHopLimit(config.lora.hop_limit);
/// ```
///
/// A channel broadcast asks for no acknowledgement, so it does not qualify, and a
/// zero we leave in place is a zero that goes out on the air. The radio reports its
/// configured limit while it is configuring the session and that is what we use;
/// this is the firmware's own fallback, for the moment before it has said.
const DEFAULT_HOP_LIMIT: u32 = 3;
/// The protocol's ceiling. The firmware ignores anything above it and falls back to
/// the default, so a radio reporting more than this is reporting nonsense.
const MAX_HOP_LIMIT: u32 = 7;

/// How long to wait for a direct message to be acknowledged before calling it
/// lost. Meshtastic offers no per-message figure the way MeshCore does; this is
/// the firmware's own retransmission budget, after which nothing more is coming.
const ACK_TIMEOUT: Duration = Duration::from_secs(30);

/// Firmware refuses to transmit faster than this, so it is a floor rather than a
/// preference.
const MIN_SEND_INTERVAL: Duration = Duration::from_secs(2);

/// Reconnection backoff, doubling from the first to the second.
const RECONNECT_DELAY_MIN: Duration = Duration::from_secs(1);
const RECONNECT_DELAY_MAX: Duration = Duration::from_secs(60);

/// A name we were given and that says something, or nothing at all. Radios that
/// were never configured report empty strings rather than omitting the field.
fn filled(name: Option<String>) -> Option<String> {
    name.filter(|name| !name.is_empty())
}

/// Where the radio is and how to reach it.
#[derive(Clone, Debug)]
enum Link {
    Tcp { host: String, port: u16 },
    Serial { port: String, baud: u32 },
}

impl std::fmt::Display for Link {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Link::Tcp { host, port } => write!(f, "{host}:{port}"),
            Link::Serial { port, baud } => write!(f, "{port}@{baud}"),
        }
    }
}

/// The two bits of a packet that say what sort of thing is going out, rather
/// than what it says.
///
/// Together rather than as a pair of arguments, because `(.., true, false)` at
/// a call site says nothing about which is which.
#[derive(Clone, Copy, Debug, Default)]
struct Outgoing {
    /// Ask the far node to acknowledge. Worth it for a direct message, where
    /// one node is expected to answer; never on a broadcast, which every hearer
    /// would answer at once.
    want_ack: bool,
    /// This text is a tapback: an emoji annotating the message named by
    /// `reply_id`, rather than something somebody typed.
    tapback: bool,
}

/// Whether the pump wants another connection or the relay is going away.
enum Outcome {
    Reconnect,
    Stop,
}

pub struct MeshtasticBackend {
    id: NetworkId,
    link: Link,
    /// Long and short names from the radio's node database, by node number.
    /// In memory only, by design: it is rebuilt on every connection anyway.
    names: SyncRwLock<HashMap<u32, Sender>>,
    /// The radio's own node number, which is how a direct message is recognized.
    /// Zero until the radio says, which is not a valid node number.
    my_node_num: AtomicU32,
    /// How far the radio is configured to let a packet travel, learnt from its LoRa
    /// config while the session is being set up. The firmware's default until then.
    hop_limit: AtomicU32,
    /// The configured connection, replaced on every reconnect. Sending needs it
    /// mutably, and sends can arrive while there is none.
    api: Mutex<Option<ConnectedStreamApi>>,
    /// Earliest instant at which the next transmission may go out.
    next_send: Mutex<Option<Instant>>,
    /// Direct messages waiting to be acknowledged, by the packet id they went out
    /// under. The acknowledgement arrives over the air, through the receive loop,
    /// long after the send returned.
    awaiting_ack: SyncMutex<HashMap<u32, oneshot::Sender<bool>>>,
}

impl MeshtasticBackend {
    pub fn new(network: &NetworkConfig) -> Result<Self> {
        let link = match &network.transport {
            Transport::Tcp { host, .. } => Link::Tcp {
                host: host.clone(),
                port: network
                    .transport
                    .tcp_port(NetworkKind::Meshtastic)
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
            my_node_num: AtomicU32::new(0),
            hop_limit: AtomicU32::new(DEFAULT_HOP_LIMIT),
            api: Mutex::new(None),
            next_send: Mutex::new(None),
            awaiting_ack: SyncMutex::new(HashMap::new()),
        })
    }

    /// Open the link and ask the radio to configure the session, which is what
    /// makes it start reporting.
    async fn connect(&self) -> Result<(PacketReceiver, ConnectedStreamApi)> {
        let api = StreamApi::new();
        let (listener, connected) = match &self.link {
            Link::Tcp { host, port } => {
                let stream = utils::stream::build_tcp_stream(format!("{host}:{port}"))
                    .await
                    .with_context(|| format!("connecting to {}", self.link))?;
                api.connect(stream).await
            }
            Link::Serial { port, baud } => {
                let stream =
                    utils::stream::build_serial_stream(port.clone(), Some(*baud), None, None)
                        .with_context(|| format!("opening {}", self.link))?;
                api.connect(stream).await
            }
        };

        let configured = connected
            .configure(utils::generate_rand_id())
            .await
            .context("configuring the session")?;
        Ok((listener, configured))
    }

    /// Connect, then forward messages until the link drops.
    async fn pump(&self, tx: &mpsc::Sender<IncomingMesh>) -> Result<Outcome> {
        let (mut listener, api) = self.connect().await?;
        info!(network = %self.id, link = %self.link, "connected");

        // The node database arrives unasked as part of configuring, so the names
        // are in hand before the first message needs one. Cleared first, in case
        // the radio is not the one we last spoke to.
        self.forget_radio();
        *self.api.lock().await = Some(api);

        let outcome = loop {
            let Some(packet) = listener.recv().await else {
                warn!(network = %self.id, "the radio closed the link");
                break Outcome::Reconnect;
            };
            if let Some(message) = self.absorb(packet)
                && tx.send(message).await.is_err()
            {
                break Outcome::Stop;
            }
        };

        // Taken back before disconnecting, so a send already waiting on the lock
        // finds nothing rather than a closed stream.
        let api = self.api.lock().await.take();
        if let Some(api) = api
            && let Err(error) = api.disconnect().await
        {
            debug!(network = %self.id, %error, "disconnecting was not clean");
        }

        Ok(outcome)
    }

    /// Take in one packet from the radio, learning from it and returning whatever
    /// part of it the router should see.
    fn absorb(&self, packet: protobufs::FromRadio) -> Option<IncomingMesh> {
        use protobufs::from_radio::PayloadVariant;

        match packet.payload_variant? {
            PayloadVariant::MyInfo(info) => {
                // Which node we are, which is the only way to tell a message
                // addressed to us from one addressed to everybody.
                self.my_node_num.store(info.my_node_num, Ordering::Relaxed);
                info!(network = %self.id, node = %PeerId::Node(info.my_node_num), "this is us");
                None
            }
            PayloadVariant::NodeInfo(node) => {
                self.remember_name(&node);
                None
            }
            PayloadVariant::Config(config) => {
                if let Some(protobufs::config::PayloadVariant::Lora(lora)) = config.payload_variant
                {
                    self.learn_hop_limit(lora.hop_limit);
                }
                None
            }
            PayloadVariant::QueueStatus(status) => {
                // The radio's own answer to a packet we handed it, and the only
                // one there is: a channel broadcast is never acknowledged by
                // anybody. `res` of zero means it went into the transmit queue,
                // and anything else means it did not go anywhere — which is worth
                // hearing about, since it otherwise looks exactly like silence.
                if status.res == 0 {
                    // Every five minutes the library sends a heartbeat and the
                    // radio answers with one of these carrying no packet id at
                    // all. Saying "queued for transmission" about that would be
                    // untrue, and would be untrue on a schedule.
                    if status.mesh_packet_id == 0 {
                        trace!(network = %self.id, "the radio answered a heartbeat");
                        return None;
                    }
                    // The radio reports how many slots are *free*, which reads
                    // backwards in a log: "15/16" looks full and means one
                    // message waiting. Reported as occupancy instead, and as two
                    // fields so there is no slash to read the wrong way round.
                    debug!(
                        network = %self.id,
                        packet = status.mesh_packet_id,
                        queued = status.maxlen.saturating_sub(status.free),
                        capacity = status.maxlen,
                        "queued for transmission"
                    );
                } else {
                    warn!(
                        network = %self.id,
                        packet = status.mesh_packet_id,
                        error = status.res,
                        "the radio refused to queue a packet"
                    );
                }
                None
            }
            PayloadVariant::Channel(channel) => {
                // Worth saying out loud, because a room is mapped to a channel by
                // index and there is nothing else to check that against. A send to
                // an index the radio has disabled is accepted and then goes
                // nowhere, which looks exactly like a working relay.
                if channel.role != protobufs::channel::Role::Disabled as i32 {
                    let name = channel
                        .settings
                        .as_ref()
                        .map(|settings| settings.name.clone())
                        .unwrap_or_default();
                    info!(
                        network = %self.id,
                        channel = channel.index,
                        name = %name,
                        "channel available"
                    );
                }
                None
            }
            PayloadVariant::ConfigCompleteId(_) => {
                let known = self.names.read().map(|names| names.len()).unwrap_or(0);
                info!(network = %self.id, nodes = known, "node database loaded");
                None
            }
            PayloadVariant::Packet(packet) => self.message(packet),
            other => {
                trace!(network = %self.id, variant = ?std::mem::discriminant(&other), "ignored");
                None
            }
        }
    }

    /// A mesh packet, if it turns out to be a text message meant for us.
    fn message(&self, packet: protobufs::MeshPacket) -> Option<IncomingMesh> {
        use protobufs::mesh_packet::PayloadVariant;

        let data = match packet.payload_variant? {
            PayloadVariant::Decoded(data) => data,
            // A channel we hold no key for. Nothing to relay, and nothing wrong.
            PayloadVariant::Encrypted(_) => {
                trace!(network = %self.id, from = packet.from, "encrypted, no key");
                return None;
            }
        };

        // The answer to a direct message of ours, which the mesh sends back as
        // its own packet naming the one it answers.
        if data.portnum == protobufs::PortNum::RoutingApp as i32 {
            self.settle(&data);
            return None;
        }

        // A node saying who it is. The database the radio hands over while the
        // session is being configured only covers nodes it already knew, so
        // without this a node that turns up afterwards — or renames itself — stays
        // nameless until the next reconnect.
        if data.portnum == protobufs::PortNum::NodeinfoApp as i32 {
            match protobufs::User::decode(&data.payload[..]) {
                Ok(user) => self.remember_user(packet.from, &user),
                Err(error) => {
                    debug!(network = %self.id, %error, "a node info we could not read");
                }
            }
            return None;
        }

        if data.portnum != protobufs::PortNum::TextMessageApp as i32 {
            trace!(network = %self.id, portnum = data.portnum, "not a text message");
            return None;
        }

        // Text on this port is UTF-8 by convention. A packet that is not is
        // corrupt or from something that is not a chat client, and guessing at
        // the bytes would put mojibake on Matrix.
        let text = match String::from_utf8(data.payload) {
            Ok(text) if !text.is_empty() => rung(&text),
            Ok(_) => return None,
            Err(error) => {
                debug!(network = %self.id, from = packet.from, %error, "text was not utf-8");
                return None;
            }
        };

        let origin = if packet.to == BROADCAST_ADDR {
            Origin::Channel(u8::try_from(packet.channel).ok()?)
        } else if packet.to == self.my_node_num.load(Ordering::Relaxed) {
            Origin::Direct(PeerId::Node(packet.from))
        } else {
            // Somebody else's private conversation, which this radio only saw in
            // passing. Not ours to repeat.
            trace!(network = %self.id, to = packet.to, "addressed to another node");
            return None;
        };

        Some(IncomingMesh {
            network: self.id.clone(),
            origin,
            sender: Some(self.sender_of(packet.from)),
            text,
            // What a reply to this would have to name. Zero is the firmware's
            // "unset", and a packet without an id is one nothing can point at.
            reference: (packet.id != 0).then_some(MessageRef::Packet(packet.id)),
            // And a reaction names the same thing: this protocol gives a packet
            // one id and everything points at it.
            reaction_ref: (packet.id != 0).then_some(MessageRef::Packet(packet.id)),
            // A tapback: the payload is an emoji and `reply_id` says what it is
            // about. Without the flag this is somebody typing a thumbs-up, which
            // is an ordinary message and stays one.
            reacts_to: (data.emoji != 0 && data.reply_id != 0)
                .then_some(MessageRef::Packet(data.reply_id)),
        })
    }

    /// Resolve a direct message of ours that the mesh has answered.
    ///
    /// A routing packet names the message it is about in `request_id`. An empty
    /// error reason is the acknowledgement; anything else is the mesh saying it
    /// could not deliver, which is worth reporting straight away rather than
    /// making the caller wait out its timeout.
    fn settle(&self, data: &protobufs::Data) {
        if data.request_id == 0 {
            return;
        }
        let Some(waiting) = self.forget_ack(data.request_id) else {
            // Somebody else's routing traffic, or ours after we stopped caring.
            trace!(network = %self.id, packet = data.request_id, "an ack we were not waiting for");
            return;
        };

        let reason = match protobufs::Routing::decode(&data.payload[..]) {
            Ok(routing) => match routing.variant {
                Some(protobufs::routing::Variant::ErrorReason(reason)) => reason,
                // A route request or reply says nothing about delivery.
                _ => return,
            },
            Err(error) => {
                debug!(network = %self.id, %error, "a routing packet we could not read");
                return;
            }
        };

        let delivered = reason == protobufs::routing::Error::None as i32;
        if delivered {
            debug!(network = %self.id, packet = data.request_id, "acknowledged");
        } else {
            debug!(
                network = %self.id,
                packet = data.request_id,
                reason,
                "the mesh could not deliver it"
            );
        }
        // Nobody left to tell is not a problem: the waiter timed out and moved on.
        let _ = waiting.send(delivered);
    }

    /// Take the waiter for a packet, if there is one.
    fn forget_ack(&self, packet: u32) -> Option<oneshot::Sender<bool>> {
        match self.awaiting_ack.lock() {
            Ok(mut waiting) => waiting.remove(&packet),
            Err(_) => {
                warn!(network = %self.id, "the pending-ack lock is poisoned");
                None
            }
        }
    }

    /// What we know about a node, which may be no more than its number.
    fn sender_of(&self, num: u32) -> Sender {
        let known = self
            .names
            .read()
            .ok()
            .and_then(|names| names.get(&num).cloned());
        let Some(known) = known else {
            return Self::unnamed(num);
        };
        // A node in the database may still have no names: a radio that was never
        // configured reports them empty. Either way the holes are filled, because
        // a template is written once and has to render for every node.
        let stand_in = Self::unnamed(num);
        Sender {
            id: known.id.or(stand_in.id),
            long_name: filled(known.long_name).or(stand_in.long_name),
            short_name: filled(known.short_name).or(stand_in.short_name),
        }
    }

    /// What to call a node that has not said who it is, in the same words the
    /// phone app uses: the address as the long name, and its last four hex digits
    /// as the short one.
    ///
    /// Both are filled rather than left empty because they are what a prefix
    /// template asks for by name. A template of `[{short}/{long}]` against a node
    /// we cannot name would otherwise render as `[/]`, which says nothing at all
    /// and looks like a bug in the relay rather than a nameless node.
    fn unnamed(num: u32) -> Sender {
        let hex = format!("{num:08x}");
        Sender {
            id: Some(PeerId::Node(num)),
            short_name: Some(hex[4..].to_owned()),
            long_name: Some(format!("!{hex}")),
        }
    }

    fn remember_name(&self, node: &protobufs::NodeInfo) {
        if let Some(user) = node.user.as_ref() {
            self.remember_user(node.num, user);
        }
    }

    /// What a node calls itself, from wherever we heard it: the database the radio
    /// hands over on connecting, or the node announcing itself later.
    fn remember_user(&self, num: u32, user: &protobufs::User) {
        let sender = Sender {
            id: Some(PeerId::Node(num)),
            long_name: Some(user.long_name.clone()),
            short_name: Some(user.short_name.clone()),
        };
        match self.names.write() {
            Ok(mut names) => {
                if names.insert(num, sender).is_none() {
                    debug!(
                        network = %self.id,
                        node = %PeerId::Node(num),
                        name = %user.long_name,
                        "a node we had not heard of"
                    );
                }
            }
            Err(_) => warn!(network = %self.id, "the name cache lock is poisoned"),
        }
    }

    /// Drop everything learnt from a radio, because the next connection may not be
    /// to the same one — and a hop limit or a name carried over from another radio
    /// would be worse than not knowing.
    fn forget_radio(&self) {
        match self.names.write() {
            Ok(mut names) => names.clear(),
            Err(_) => warn!(network = %self.id, "the name cache lock is poisoned"),
        }
        self.hop_limit.store(DEFAULT_HOP_LIMIT, Ordering::Relaxed);
        // Anything that was in flight when the link went is not going to be
        // acknowledged now. Dropping the waiters closes their channels, which
        // tells whoever is waiting straight away rather than at the timeout.
        if let Ok(mut waiting) = self.awaiting_ack.lock() {
            let abandoned = waiting.len();
            if abandoned > 0 {
                debug!(network = %self.id, abandoned, "direct messages left unacknowledged");
            }
            waiting.clear();
        }
    }

    /// Take the hop limit from the radio's LoRa config, if it is one the protocol
    /// allows. Zero means the radio is itself relying on the firmware default, and
    /// anything above the ceiling is a value the firmware would refuse; either way
    /// the default is the honest answer rather than the number as reported.
    fn learn_hop_limit(&self, reported: u32) {
        let hops = if (1..=MAX_HOP_LIMIT).contains(&reported) {
            reported
        } else {
            DEFAULT_HOP_LIMIT
        };
        self.hop_limit.store(hops, Ordering::Relaxed);
        info!(network = %self.id, hops, "hop limit for what we send");
    }

    /// Wait until this network's turn to transmit comes round. Done before
    /// reaching for the connection, so the wait is not spent holding it.
    async fn pace(&self) {
        let mut next_send = self.next_send.lock().await;
        if let Some(at) = *next_send {
            sleep_until(at).await;
        }
        *next_send = Some(Instant::now() + MIN_SEND_INTERVAL);
    }

    /// The packet we would put on the air to say this, addressed as told.
    ///
    /// Built by hand rather than through the crate's `send_text`, which offers no
    /// way to set a hop limit and leaves the field at zero. See [`DEFAULT_HOP_LIMIT`]
    /// for why that alone is enough to make a relay look like it is working while
    /// nothing it says travels past the nodes in earshot. Naming a message to
    /// reply to is the other thing `send_text` cannot express.
    fn outgoing(
        &self,
        to: u32,
        channel: MeshChannel,
        text: &str,
        reply_to: Option<&MessageRef>,
        kind: Outgoing,
    ) -> protobufs::MeshPacket {
        protobufs::MeshPacket {
            payload_variant: Some(protobufs::mesh_packet::PayloadVariant::Decoded(
                protobufs::Data {
                    portnum: protobufs::PortNum::TextMessageApp as i32,
                    payload: text.as_bytes().to_vec(),
                    // Zero is what an ordinary message carries, so an unanswered
                    // one needs no special case.
                    reply_id: match reply_to {
                        Some(MessageRef::Packet(id)) => *id,
                        // Nothing else names a Meshtastic packet, and zero
                        // is what an ordinary message carries.
                        _ => 0,
                    },
                    // The one bit that tells a tapback from somebody typing a
                    // thumbs-up on its own. Clients read it together with
                    // `reply_id`, and neither means anything without the other.
                    emoji: u32::from(kind.tapback),
                    ..Default::default()
                },
            )),
            // The firmware overwrites both of these — it refuses to let a client
            // name itself, and stamps its own arrival time — but they cost nothing
            // and make the packet readable in a log before it is sent.
            from: self.my_node_num.load(Ordering::Relaxed),
            to,
            id: utils::generate_rand_id(),
            channel: channel.channel(),
            hop_limit: self.hop_limit.load(Ordering::Relaxed),
            // Asked for on a direct message, where one node is expected to answer
            // and the answer means something. Never on a broadcast: there is no
            // single node it would come from, and asking would have every hearer
            // reply.
            want_ack: kind.want_ack,
            // What the reference client sends for a message a person typed. Left
            // unset the firmware picks for us, and picks lower.
            priority: protobufs::mesh_packet::Priority::Reliable as i32,
            ..Default::default()
        }
    }

    /// Which packet a reaction from Matrix is about.
    ///
    /// Only a packet id names one. A fingerprint or an author names a MeshCore
    /// message, and a reaction with neither is about something this mesh never
    /// carried or has already been forgotten.
    fn tapback_target(&self, reaction: &Reaction<'_>) -> Result<MessageRef> {
        match reaction.about {
            Some(MessageRef::Packet(id)) => Ok(MessageRef::Packet(*id)),
            _ => bail!(
                "nothing on {} for a reaction to name, so it stays in Matrix",
                self.id
            ),
        }
    }

    /// Hand text to the radio, addressed as told, and report the id it went out
    /// under so that an answer to it can be recognized later.
    async fn transmit(
        &self,
        to: u32,
        channel: u8,
        text: &str,
        reply_to: Option<MessageRef>,
        kind: Outgoing,
    ) -> Result<MessageRef> {
        let channel = MeshChannel::new(u32::from(channel)).map_err(|error| {
            anyhow::anyhow!("channel {channel} is not one a radio has: {error}")
        })?;

        self.pace().await;

        let mut held = self.api.lock().await;
        let api = match held.as_mut() {
            Some(api) => api,
            None => bail!("network {:?} is not connected", self.id),
        };

        let packet = self.outgoing(to, channel, text, reply_to.as_ref(), kind);
        let id = MessageRef::Packet(packet.id);
        // Logged before sending, and with the packet id, because that is what the
        // radio's queue report comes back naming.
        debug!(
            network = %self.id,
            packet = packet.id,
            channel = packet.channel,
            hops = packet.hop_limit,
            reply_to = reply_to.as_ref().map(MessageRef::to_string),
            "handing a packet to the radio"
        );
        api.send_to_radio_packet(Some(protobufs::to_radio::PayloadVariant::Packet(packet)))
            .await
            .with_context(|| format!("sending on {}", self.id))?;
        Ok(id)
    }
}

#[async_trait]
impl MeshBackend for MeshtasticBackend {
    fn id(&self) -> &str {
        &self.id
    }

    fn kind(&self) -> MeshKind {
        MeshKind::Meshtastic
    }

    /// Straight from the protobuf definitions, so it tracks the protocol rather
    /// than a guess.
    fn max_payload(&self) -> usize {
        protobufs::Constants::DataPayloadLen as usize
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

    /// No relay watch: a Meshtastic radio does not report the packets it merely
    /// overhears, so there is no way to notice one of ours being repeated.
    async fn send_channel(
        &self,
        channel: u8,
        text: &str,
        reply_to: Option<MessageRef>,
    ) -> Result<Broadcast> {
        let reference = self
            .transmit(BROADCAST_ADDR, channel, text, reply_to, Outgoing::default())
            .await?;
        Ok(Broadcast {
            reference: Some(reference.clone()),
            reaction_ref: Some(reference),
            // Meshtastic radios do not report what they overhear, so there is
            // no way to tell who carried this.
            relays: None,
        })
    }

    async fn send_direct(&self, peer: &PeerId, text: &str) -> Result<Delivery> {
        let PeerId::Node(num) = peer else {
            bail!("{peer} is not a Meshtastic address");
        };
        // The primary channel, which is where a direct message goes: the address
        // is what makes it private, not the channel.
        let sent = self
            .transmit(
                *num,
                0,
                text,
                None,
                Outgoing {
                    want_ack: true,
                    tapback: false,
                },
            )
            .await?;
        let MessageRef::Packet(id) = sent else {
            unreachable!("this backend only ever sends packets");
        };

        // Registered after the send rather than before, because an acknowledgement
        // cannot arrive for a packet the radio was never given, and a send that
        // failed would otherwise leave an entry nothing will ever resolve.
        let (tx, ack) = oneshot::channel();
        match self.awaiting_ack.lock() {
            Ok(mut waiting) => {
                waiting.insert(id, tx);
            }
            Err(_) => warn!(network = %self.id, "the pending-ack lock is poisoned"),
        }
        Ok(Delivery {
            reaction_ref: Some(sent),
            ack,
            within: ACK_TIMEOUT,
        })
    }

    /// A tapback: the emoji as the payload, the packet it is about in
    /// `reply_id`, and the `emoji` flag that tells the two apart. The sender's
    /// name is not written into it — the packet carries our node number and
    /// every client resolves that itself — so the prefix goes unused here.
    async fn react_channel(&self, channel: u8, reaction: &Reaction<'_>) -> Result<()> {
        let about = self.tapback_target(reaction)?;
        self.transmit(
            BROADCAST_ADDR,
            channel,
            reaction.emoji,
            Some(about),
            Outgoing {
                want_ack: false,
                tapback: true,
            },
        )
        .await
        .map(|_| ())
    }

    /// The same packet, addressed to one node. No acknowledgement is asked for:
    /// there is nothing to report about an annotation, and a tick on a reaction
    /// would say less than the reaction itself.
    async fn react_direct(&self, peer: &PeerId, reaction: &Reaction<'_>) -> Result<()> {
        let PeerId::Node(num) = peer else {
            bail!("{peer} is not a Meshtastic address");
        };
        let about = self.tapback_target(reaction)?;
        self.transmit(
            *num,
            0,
            reaction.emoji,
            Some(about),
            Outgoing {
                want_ack: false,
                tapback: true,
            },
        )
        .await
        .map(|_| ())
    }

    fn resolve_name(&self, peer: &PeerId) -> Option<String> {
        let PeerId::Node(num) = peer else {
            return None;
        };
        self.names
            .read()
            .ok()?
            .get(num)
            .and_then(|sender| sender.display_name().map(str::to_owned))
    }

    /// Zero until the radio has said who it is, which is also what an unknown
    /// node number looks like, so neither is claimed as an address.
    fn own_address(&self) -> Option<PeerId> {
        match self.my_node_num.load(Ordering::Relaxed) {
            0 => None,
            num => Some(PeerId::Node(num)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn network(transport: Transport) -> NetworkConfig {
        NetworkConfig {
            name: "lora".to_owned(),
            kind: NetworkKind::Meshtastic,
            transport,
        }
    }

    fn backend(transport: Transport) -> MeshtasticBackend {
        MeshtasticBackend::new(&network(transport)).expect("valid transport")
    }

    fn offline_backend() -> MeshtasticBackend {
        backend(Transport::Tcp {
            host: "radio".to_owned(),
            port: None,
        })
    }

    /// A text message packet, shaped as the radio sends one.
    fn text_packet(from: u32, to: u32, channel: u32, text: &str) -> protobufs::MeshPacket {
        protobufs::MeshPacket {
            from,
            to,
            channel,
            payload_variant: Some(protobufs::mesh_packet::PayloadVariant::Decoded(
                protobufs::Data {
                    portnum: protobufs::PortNum::TextMessageApp as i32,
                    payload: text.as_bytes().to_vec(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }
    }

    /// What the mesh sends back about a direct message of ours: a routing packet
    /// naming the one it answers, carrying a reason of zero for success.
    fn routing_packet(about: u32, reason: protobufs::routing::Error) -> protobufs::MeshPacket {
        let routing = protobufs::Routing {
            variant: Some(protobufs::routing::Variant::ErrorReason(reason as i32)),
        };
        protobufs::MeshPacket {
            from: 9,
            to: 42,
            payload_variant: Some(protobufs::mesh_packet::PayloadVariant::Decoded(
                protobufs::Data {
                    portnum: protobufs::PortNum::RoutingApp as i32,
                    payload: routing.encode_to_vec(),
                    request_id: about,
                    ..Default::default()
                },
            )),
            ..Default::default()
        }
    }

    /// Put a waiter in the table by hand, since sending one needs a radio.
    fn expecting_ack(backend: &MeshtasticBackend, packet: u32) -> oneshot::Receiver<bool> {
        let (tx, rx) = oneshot::channel();
        backend
            .awaiting_ack
            .lock()
            .expect("a fresh lock")
            .insert(packet, tx);
        rx
    }

    #[test]
    fn an_acknowledgement_settles_the_message_it_names() {
        let backend = offline_backend();
        let mut waiting = expecting_ack(&backend, 7);

        assert!(
            backend
                .message(routing_packet(7, protobufs::routing::Error::None))
                .is_none(),
            "routing traffic is not something to relay"
        );
        assert_eq!(
            waiting.try_recv(),
            Ok(true),
            "an empty error reason is the acknowledgement"
        );
    }

    #[test]
    fn a_failure_to_deliver_settles_it_too() {
        let backend = offline_backend();
        let mut waiting = expecting_ack(&backend, 7);

        backend.message(routing_packet(7, protobufs::routing::Error::NoRoute));
        assert_eq!(
            waiting.try_recv(),
            Ok(false),
            "knowing it failed beats waiting out the timeout"
        );
    }

    #[test]
    fn an_acknowledgement_for_something_else_is_left_alone() {
        let backend = offline_backend();
        let mut waiting = expecting_ack(&backend, 7);

        backend.message(routing_packet(999, protobufs::routing::Error::None));
        assert_eq!(
            waiting.try_recv(),
            Err(oneshot::error::TryRecvError::Empty),
            "another node's routing traffic must not settle ours"
        );
    }

    /// A link that drops takes every answer still in flight with it, and saying
    /// so at once beats leaving the waiter to time out.
    #[test]
    fn a_reconnect_abandons_what_was_in_flight() {
        let backend = offline_backend();
        let mut waiting = expecting_ack(&backend, 7);

        backend.forget_radio();
        assert_eq!(
            waiting.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        );
    }

    #[test]
    fn a_direct_message_asks_to_be_acknowledged() {
        let backend = offline_backend();
        let direct = backend.outgoing(
            9,
            MeshChannel::new(0).expect("channel nought"),
            "hola",
            None,
            Outgoing {
                want_ack: true,
                tapback: false,
            },
        );
        assert!(direct.want_ack, "nobody would answer otherwise");

        let broadcast = backend.outgoing(
            BROADCAST_ADDR,
            MeshChannel::new(0).expect("channel nought"),
            "hola",
            None,
            Outgoing::default(),
        );
        assert!(
            !broadcast.want_ack,
            "asking a whole channel to answer would flood it"
        );
    }

    fn node_info(num: u32, long: &str, short: &str) -> protobufs::NodeInfo {
        protobufs::NodeInfo {
            num,
            user: Some(protobufs::User {
                id: format!("!{num:08x}"),
                long_name: long.to_owned(),
                short_name: short.to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn resolves_the_default_tcp_port() {
        assert_eq!(
            backend(Transport::Tcp {
                host: "192.0.2.41".to_owned(),
                port: None,
            })
            .link
            .to_string(),
            "192.0.2.41:4403"
        );
    }

    #[test]
    fn honours_an_explicit_tcp_port() {
        assert_eq!(
            backend(Transport::Tcp {
                host: "radio".to_owned(),
                port: Some(4404),
            })
            .link
            .to_string(),
            "radio:4404"
        );
    }

    #[test]
    fn takes_the_payload_budget_from_the_protocol() {
        // 233 today; the point is that it comes from the protobufs, not from us.
        assert_eq!(offline_backend().max_payload(), 233);
    }

    #[test]
    fn a_broadcast_becomes_a_channel_message() {
        let backend = offline_backend();
        backend.remember_name(&node_info(7, "Alice Cooper", "ALCO"));

        let message = backend
            .message(text_packet(7, BROADCAST_ADDR, 2, "bos dias"))
            .expect("a broadcast text message must be relayed");

        assert_eq!(message.network, "lora");
        assert_eq!(message.origin, Origin::Channel(2));
        assert_eq!(message.text, "bos dias");

        // Unlike MeshCore, the sender is on the wire and the name comes from the
        // radio's own database.
        let sender = message
            .sender
            .expect("a Meshtastic packet says who sent it");
        assert_eq!(sender.id, Some(PeerId::Node(7)));
        assert_eq!(sender.display_name(), Some("Alice Cooper"));
    }

    /// Word for word what a radio with `canned_message.send_bell` puts on the
    /// air: the predefined text with an ASCII BEL stuck on the end, which the
    /// receiving firmware reads as "sound the buzzer" and everything else
    /// carries around as a control character.
    #[test]
    fn a_canned_message_rings_where_there_is_no_buzzer() {
        let backend = offline_backend();
        let message = backend
            .message(text_packet(7, BROADCAST_ADDR, 0, "Recibido\u{7}"))
            .expect("a canned message is a message");

        assert_eq!(message.text, "Recibido 🔔");
    }

    #[test]
    fn the_bell_is_lifted_out_wherever_it_sits() {
        // One mark, at the end, however many came and wherever they were.
        assert_eq!(rung("\u{7}vuelvo ya\u{7}"), "vuelvo ya 🔔");
        // Even in the middle, which no firmware writes but nothing forbids.
        assert_eq!(rung("a medias\u{7}palabra"), "a mediaspalabra 🔔");
        // A message that is nothing but an alarm still says something.
        assert_eq!(rung("\u{7}"), "🔔");
        // And text without one is not touched at all.
        assert_eq!(rung("bos dias"), "bos dias");
    }

    #[test]
    fn a_message_addressed_to_us_becomes_a_direct_one() {
        let backend = offline_backend();
        backend.my_node_num.store(42, Ordering::Relaxed);

        let message = backend
            .message(text_packet(7, 42, 0, "estas ahi?"))
            .expect("a message to us must be relayed");
        assert_eq!(message.origin, Origin::Direct(PeerId::Node(7)));
    }

    #[test]
    fn a_message_addressed_to_somebody_else_is_left_alone() {
        let backend = offline_backend();
        backend.my_node_num.store(42, Ordering::Relaxed);

        assert!(
            backend.message(text_packet(7, 99, 0, "private")).is_none(),
            "a conversation this radio only overheard is not ours to repeat"
        );
    }

    #[test]
    fn an_unknown_sender_is_named_the_way_the_app_names_it() {
        let backend = offline_backend();
        let message = backend
            .message(text_packet(0xadb2_c99a, BROADCAST_ADDR, 0, "hola"))
            .expect("relayed even with nobody to name");

        let sender = message.sender.expect("the number is always there");
        assert_eq!(sender.id, Some(PeerId::Node(0xadb2_c99a)));
        // Both filled, and not merely for tidiness: a prefix template asks for
        // them by name, and `[{short}/{long}]` against empty ones renders `[/]`.
        assert_eq!(sender.long_name.as_deref(), Some("!adb2c99a"));
        assert_eq!(sender.short_name.as_deref(), Some("c99a"));
        assert_eq!(sender.display_name(), Some("!adb2c99a"));
    }

    /// A radio that was never given a name reports empty strings rather than
    /// leaving the fields out, which produces the same empty template.
    #[test]
    fn a_node_with_blank_names_is_treated_as_unnamed() {
        let backend = offline_backend();
        backend.absorb(protobufs::FromRadio {
            payload_variant: Some(protobufs::from_radio::PayloadVariant::NodeInfo(node_info(
                0xadb2_c99a,
                "",
                "",
            ))),
            ..Default::default()
        });

        let sender = backend.sender_of(0xadb2_c99a);
        assert_eq!(sender.long_name.as_deref(), Some("!adb2c99a"));
        assert_eq!(sender.short_name.as_deref(), Some("c99a"));
    }

    /// And a name we do have wins over the stand-in, one field at a time.
    #[test]
    fn a_real_name_is_never_replaced_by_an_address() {
        let backend = offline_backend();
        backend.absorb(protobufs::FromRadio {
            payload_variant: Some(protobufs::from_radio::PayloadVariant::NodeInfo(node_info(
                0xadb2_c99a,
                "EA1CUE",
                "",
            ))),
            ..Default::default()
        });

        let sender = backend.sender_of(0xadb2_c99a);
        assert_eq!(sender.long_name.as_deref(), Some("EA1CUE"));
        assert_eq!(
            sender.short_name.as_deref(),
            Some("c99a"),
            "only the missing half is filled in"
        );
    }

    /// The bug this was written for: the node database arrives while the session
    /// is being configured and covers only what the radio already knew. A node
    /// that turns up afterwards announces itself with one of these, and until it
    /// was read such a node reached Matrix with no name at all.
    ///
    /// The names are the ones a real node on the Galicia mesh advertises, emoji
    /// and all, because that is what proves the payload is decoded rather than
    /// merely accepted.
    #[test]
    fn a_node_announcing_itself_later_is_learnt() {
        let backend = offline_backend();
        let num = 0xadb2_c99a;
        let user = protobufs::User {
            id: "!adb2c99a".to_owned(),
            long_name: "🚖 EA1CUE TRABAJO TRIVES🏔️".to_owned(),
            short_name: "061".to_owned(),
            ..Default::default()
        };

        let mut packet = text_packet(num, BROADCAST_ADDR, 0, "");
        if let Some(protobufs::mesh_packet::PayloadVariant::Decoded(data)) =
            packet.payload_variant.as_mut()
        {
            data.portnum = protobufs::PortNum::NodeinfoApp as i32;
            data.payload = user.encode_to_vec();
        }

        assert!(
            backend.message(packet).is_none(),
            "a node introducing itself is not a message to relay"
        );

        let learnt = backend.sender_of(num);
        assert_eq!(
            learnt.display_name(),
            Some("🚖 EA1CUE TRABAJO TRIVES🏔️"),
            "and the next message from it must carry a name"
        );
        assert_eq!(learnt.short_name.as_deref(), Some("061"));
    }

    #[test]
    fn only_text_messages_are_relayed() {
        let backend = offline_backend();

        let mut telemetry = text_packet(7, BROADCAST_ADDR, 0, "not really text");
        if let Some(protobufs::mesh_packet::PayloadVariant::Decoded(data)) =
            telemetry.payload_variant.as_mut()
        {
            data.portnum = protobufs::PortNum::TelemetryApp as i32;
        }
        assert!(
            backend.message(telemetry).is_none(),
            "telemetry is not chat"
        );

        let encrypted = protobufs::MeshPacket {
            from: 7,
            to: BROADCAST_ADDR,
            payload_variant: Some(protobufs::mesh_packet::PayloadVariant::Encrypted(vec![
                1, 2, 3,
            ])),
            ..Default::default()
        };
        assert!(
            backend.message(encrypted).is_none(),
            "a channel we hold no key for is nothing to relay"
        );

        let empty = text_packet(7, BROADCAST_ADDR, 0, "");
        assert!(
            backend.message(empty).is_none(),
            "an empty body is not news"
        );
    }

    #[test]
    fn refuses_text_that_is_not_utf8() {
        let backend = offline_backend();
        let mut packet = text_packet(7, BROADCAST_ADDR, 0, "");
        if let Some(protobufs::mesh_packet::PayloadVariant::Decoded(data)) =
            packet.payload_variant.as_mut()
        {
            data.payload = vec![0xff, 0xfe];
        }
        assert!(
            backend.message(packet).is_none(),
            "guessing at the bytes would put mojibake on Matrix"
        );
    }

    #[test]
    fn learns_who_it_is_and_who_else_is_out_there() {
        let backend = offline_backend();

        backend.absorb(protobufs::FromRadio {
            payload_variant: Some(protobufs::from_radio::PayloadVariant::MyInfo(
                protobufs::MyNodeInfo {
                    my_node_num: 42,
                    ..Default::default()
                },
            )),
            ..Default::default()
        });
        assert_eq!(backend.my_node_num.load(Ordering::Relaxed), 42);

        backend.absorb(protobufs::FromRadio {
            payload_variant: Some(protobufs::from_radio::PayloadVariant::NodeInfo(node_info(
                7, "Alice", "AL",
            ))),
            ..Default::default()
        });
        assert_eq!(
            backend.resolve_name(&PeerId::Node(7)),
            Some("Alice".to_owned())
        );
        assert_eq!(backend.resolve_name(&PeerId::Node(8)), None);
        assert_eq!(backend.resolve_name(&PeerId::KeyPrefix([0; 6])), None);
    }

    #[test]
    fn a_reconnect_forgets_what_the_last_radio_said() {
        let backend = offline_backend();
        backend.remember_name(&node_info(7, "Alice", "AL"));
        backend.learn_hop_limit(7);

        backend.forget_radio();

        assert_eq!(backend.resolve_name(&PeerId::Node(7)), None);
        assert_eq!(
            backend.hop_limit.load(Ordering::Relaxed),
            DEFAULT_HOP_LIMIT,
            "another radio's hop limit is not one to keep"
        );
    }

    /// A LoRa config, as the radio sends one while configuring the session.
    fn lora_config(hop_limit: u32) -> protobufs::FromRadio {
        protobufs::FromRadio {
            payload_variant: Some(protobufs::from_radio::PayloadVariant::Config(
                protobufs::Config {
                    payload_variant: Some(protobufs::config::PayloadVariant::Lora(
                        protobufs::config::LoRaConfig {
                            hop_limit,
                            ..Default::default()
                        },
                    )),
                },
            )),
            ..Default::default()
        }
    }

    /// The three fields that make a packet a tapback rather than somebody
    /// typing a thumbs-up, which is a distinction only `emoji` draws.
    #[test]
    fn a_tapback_says_it_is_one() {
        let packet = offline_backend().outgoing(
            BROADCAST_ADDR,
            MeshChannel::new(0).expect("channel nought"),
            "\u{1f44d}",
            Some(&MessageRef::Packet(0xbeef)),
            Outgoing {
                want_ack: false,
                tapback: true,
            },
        );
        let Some(protobufs::mesh_packet::PayloadVariant::Decoded(data)) = packet.payload_variant
        else {
            panic!("a text packet carries decoded data");
        };
        assert_eq!(data.payload, "\u{1f44d}".as_bytes());
        assert_eq!(data.reply_id, 0xbeef, "a tapback has to point at something");
        assert_eq!(data.emoji, 1);
        assert!(
            !packet.want_ack,
            "an annotation is not worth a round trip of its own"
        );
    }

    /// The regression that matters most in this file. A packet sent with a hop limit
    /// of zero is transmitted and then repeated by nobody, so it reaches whatever is
    /// in earshot and stops there — a relay that looks connected, queues its
    /// packets, reports no error and is heard by nothing.
    #[test]
    fn an_outgoing_packet_is_always_allowed_some_hops() {
        let packet = offline_backend().outgoing(
            BROADCAST_ADDR,
            MeshChannel::new(0).expect("channel nought"),
            "bos dias",
            None,
            Outgoing::default(),
        );
        assert_ne!(
            packet.hop_limit, 0,
            "a message nobody may repeat is a message nobody hears"
        );
        assert_eq!(packet.hop_limit, DEFAULT_HOP_LIMIT);
    }

    #[test]
    fn takes_the_hop_limit_from_the_radio() {
        let backend = offline_backend();
        backend.absorb(lora_config(5));

        let packet = backend.outgoing(
            BROADCAST_ADDR,
            MeshChannel::new(0).expect("channel nought"),
            "bos dias",
            None,
            Outgoing::default(),
        );
        assert_eq!(packet.hop_limit, 5);
    }

    #[test]
    fn a_hop_limit_no_radio_would_honour_falls_back_to_the_default() {
        let backend = offline_backend();

        // Zero is what a radio reports when it is itself relying on the firmware
        // default, and eight is above the protocol's ceiling of seven, which the
        // firmware answers by using the default too. Repeating either back would be
        // repeating a number that means something else.
        for reported in [0, MAX_HOP_LIMIT + 1, 255] {
            backend.absorb(lora_config(reported));
            assert_eq!(
                backend.hop_limit.load(Ordering::Relaxed),
                DEFAULT_HOP_LIMIT,
                "a reported limit of {reported} is not one to send with"
            );
        }
    }

    /// What we put on the air, beyond the hop limit: the fields the firmware reads
    /// to decide where a packet goes and how it is treated once queued.
    #[test]
    fn an_outgoing_packet_says_what_it_is() {
        let backend = offline_backend();
        backend.my_node_num.store(42, Ordering::Relaxed);

        let packet = backend.outgoing(
            9,
            MeshChannel::new(3).expect("channel three"),
            "hola",
            None,
            Outgoing::default(),
        );

        assert_eq!(packet.from, 42);
        assert_eq!(packet.to, 9);
        assert_eq!(packet.channel, 3);
        assert_ne!(packet.id, 0, "the firmware would have to invent one");
        assert!(!packet.want_ack, "a relay is not waiting for an answer");
        assert_eq!(
            packet.priority,
            protobufs::mesh_packet::Priority::Reliable as i32
        );

        let Some(protobufs::mesh_packet::PayloadVariant::Decoded(data)) = packet.payload_variant
        else {
            panic!("a text message goes out decoded, for the radio to encrypt");
        };
        assert_eq!(data.portnum, protobufs::PortNum::TextMessageApp as i32);
        assert_eq!(data.payload, b"hola");
    }

    #[tokio::test]
    async fn refuses_to_send_while_disconnected() {
        let error = offline_backend()
            .send_channel(0, "hola", None)
            .await
            .expect_err("sending without a link must fail");
        assert!(error.to_string().contains("not connected"), "{error}");
    }

    #[tokio::test]
    async fn refuses_a_channel_no_radio_has() {
        // Meshtastic has eight, numbered nought to seven.
        let error = offline_backend()
            .send_channel(9, "hola", None)
            .await
            .expect_err("channel nine must be refused");
        assert!(error.to_string().contains("not one a radio has"), "{error}");
    }

    #[tokio::test]
    async fn refuses_a_direct_message_to_a_meshcore_address() {
        let error = offline_backend()
            .send_direct(&PeerId::KeyPrefix([0; 6]), "hola")
            .await
            .expect_err("a key prefix is not a Meshtastic address");
        assert!(
            error.to_string().contains("not a Meshtastic address"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn paces_transmissions() {
        let backend = offline_backend();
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
        let error = MeshtasticBackend::new(&network(Transport::Ble {
            address: "AA:BB:CC:DD:EE:FF".to_owned(),
        }))
        .err()
        .expect("BLE must be refused in a build without the feature");
        assert!(error.to_string().contains("`ble` feature"), "{error}");
    }

    /// Where the hardware test is to look for a radio, or nothing when there is
    /// none to hand.
    ///
    /// `LORATRIX_MESHTASTIC_PORT` is there because what answers is not always
    /// the radio: a node serves a limited number of clients, so a mesh that is
    /// being used for anything else usually has a proxy or a splitter in front
    /// of it, and that is what a test should be pointed at.
    fn radio() -> Option<Transport> {
        let host = std::env::var_os("LORATRIX_MESHTASTIC_HOST")?;
        Some(Transport::Tcp {
            host: host.to_string_lossy().into_owned(),
            port: std::env::var("LORATRIX_MESHTASTIC_PORT")
                .ok()
                .and_then(|port| port.parse().ok()),
        })
    }

    /// Hardware in the loop. Ignored because it needs a radio; point it at one,
    /// or at whatever is fronting it, and run it explicitly:
    ///
    /// ```sh
    /// LORATRIX_MESHTASTIC_HOST=192.0.2.41 cargo test --all-features -- \
    ///     --ignored --nocapture meshtastic_radio
    /// ```
    ///
    /// It only listens. Nothing is transmitted, so running it costs no airtime.
    #[tokio::test]
    #[ignore = "needs a real Meshtastic radio; set LORATRIX_MESHTASTIC_HOST"]
    async fn talks_to_a_real_meshtastic_radio() {
        let Some(link) = radio() else {
            // Skipped rather than failed: running the ignored tests with only one
            // kind of radio to hand should not look like a broken relay.
            println!("LORATRIX_MESHTASTIC_HOST is unset, so there is no radio to talk to");
            return;
        };
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .try_init();
        let backend = backend(link);

        let (tx, mut rx) = mpsc::channel(16);
        let listener = tokio::spawn(async move {
            let mut seen = 0;
            while let Some(message) = rx.recv().await {
                println!("received {message:?}");
                seen += 1;
            }
            seen
        });

        let listen = std::env::var("LORATRIX_MESHTASTIC_LISTEN_SECS")
            .ok()
            .and_then(|secs| secs.parse().ok())
            .unwrap_or(30);
        println!("listening for {listen}s");
        match tokio::time::timeout(Duration::from_secs(listen), backend.pump(&tx)).await {
            Err(_elapsed) => {}
            Ok(Ok(Outcome::Reconnect)) => panic!("the link dropped before the test was done"),
            Ok(Ok(Outcome::Stop)) => panic!("the receiving end went away"),
            Ok(Err(error)) => panic!("{error:#}"),
        }

        let names = backend.names.read().expect("uncontended").clone();
        let sample: Vec<Option<&str>> = names.values().take(5).map(Sender::display_name).collect();
        println!("{} node(s) known, for example {sample:?}", names.len());
        println!(
            "we are {}",
            PeerId::Node(backend.my_node_num.load(Ordering::Relaxed))
        );

        drop(tx);
        let seen = listener.await.expect("the listener does not panic");
        println!("{seen} message(s) relayed while listening");

        // Learning our own node number is what proves the session was configured:
        // the radio sends it unasked, and nothing else arrives before it.
        assert_ne!(
            backend.my_node_num.load(Ordering::Relaxed),
            0,
            "the radio should have told us which node it is"
        );
    }
}
