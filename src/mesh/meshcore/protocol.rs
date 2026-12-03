//! The MeshCore companion protocol, as far as a relay has to speak it: the
//! framing, the five commands it sends and what the radio answers or pushes.
//! Pure — bytes in, values out, and the other way round — so all of it is
//! testable without a radio.
//!
//! MeshCore publishes no schema to generate this from. The layouts are the
//! firmware's own, from `examples/companion_radio/MyMesh.cpp`, and this
//! reading of them is lifted from meshctl, which speaks the same protocol
//! against real radios. Every value is little endian.
//!
//! A frame is a header byte — `<` from the client, `>` from the radio — the
//! payload's length as a `u16`, and the payload: a code and whatever it
//! carries. Codes below `0x80` answer the command just sent; from `0x80` on
//! the radio pushes them on its own, which is the distinction [`Response`]
//! keeps and the whole reason a client can tell an answer from an arrival.
//!
//! Only what the relay uses is here. The protocol has four dozen more
//! commands — radio parameters, logins, traces, a node's console — and none
//! of them belongs in a program whose job is to carry text.

/// What the radio accepts a frame as.
const FROM_CLIENT: u8 = b'<';
/// And what it marks its own with.
const FROM_RADIO: u8 = b'>';

/// The header: the marker and the length.
const HEADER_SIZE: usize = 3;

/// More than any frame the firmware sends. A header claiming more than this is
/// noise that happened to start with a `>`.
const MAX_PAYLOAD: usize = 1024;

/// Wrap a command for the radio. [`None`] if it would not fit a frame, which
/// nothing this program sends ever does.
pub fn encode(payload: &[u8]) -> Option<Vec<u8>> {
    let len = u16::try_from(payload.len()).ok()?;
    if payload.len() > MAX_PAYLOAD {
        return None;
    }
    let mut framed = Vec::with_capacity(HEADER_SIZE + payload.len());
    framed.push(FROM_CLIENT);
    framed.extend_from_slice(&len.to_le_bytes());
    framed.extend_from_slice(payload);
    Some(framed)
}

/// Splits what arrives on the link into payloads.
///
/// Bytes before a header are dropped rather than buffered: a radio on serial
/// prints its own log between frames, and a stream that is resynchronized on
/// the next `>` reads through that instead of giving up on it.
#[derive(Debug, Default)]
pub struct FrameParser {
    buffer: Vec<u8>,
}

impl FrameParser {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed what was read, take whatever frames that completed.
    pub fn feed(&mut self, data: &[u8]) -> Vec<Vec<u8>> {
        self.buffer.extend_from_slice(data);
        let mut frames = Vec::new();
        loop {
            match self.buffer.iter().position(|byte| *byte == FROM_RADIO) {
                Some(start) => self.buffer.drain(..start),
                // Nothing in what is held can begin a frame.
                None => {
                    self.buffer.clear();
                    break;
                }
            };
            if self.buffer.len() < HEADER_SIZE {
                break;
            }
            let len = usize::from(u16::from_le_bytes([self.buffer[1], self.buffer[2]]));
            // A length no frame has means this `>` was part of something else.
            if len == 0 || len > MAX_PAYLOAD {
                self.buffer.drain(..1);
                continue;
            }
            if self.buffer.len() < HEADER_SIZE + len {
                break;
            }
            self.buffer.drain(..HEADER_SIZE);
            frames.push(self.buffer.drain(..len).collect());
        }
        frames
    }
}

/// The commands the relay sends, and nothing else the protocol has.
pub mod command {
    const APP_START: u8 = 0x01;
    const SEND_TEXT: u8 = 0x02;
    const SEND_CHANNEL_TEXT: u8 = 0x03;
    const GET_CONTACTS: u8 = 0x04;
    const SYNC_NEXT_MESSAGE: u8 = 0x0a;
    const GET_CHANNEL: u8 = 0x1f;

    /// Plain text, as opposed to a node's console command or a signed message.
    const TEXT_PLAIN: u8 = 0;

    /// Open a session, naming the app that connects: seven reserved bytes and
    /// then the name, which the firmware prints on its serial console and
    /// nothing else ever sees. Answered with [`SelfInfo`].
    ///
    /// [`SelfInfo`]: super::SelfInfo
    pub fn app_start(name: &str) -> Vec<u8> {
        let mut payload = vec![APP_START, 0, 0, 0, 0, 0, 0, 0];
        payload.extend_from_slice(name.as_bytes());
        payload
    }

    /// Every contact changed since `since`, or all of them for zero. Answered
    /// with a start, a contact per frame, and an end.
    pub fn get_contacts(since: u32) -> Vec<u8> {
        let mut payload = vec![GET_CONTACTS];
        if since > 0 {
            payload.extend_from_slice(&since.to_le_bytes());
        }
        payload
    }

    /// The next message the radio is holding, or `NoMoreMessages`. This is the
    /// whole of how messages arrive: the radio says there are some and the
    /// client asks for them one at a time.
    pub fn sync_next_message() -> Vec<u8> {
        vec![SYNC_NEXT_MESSAGE]
    }

    /// A direct message to the contact a key prefix names. Answered with
    /// `MessageSent`, whose tag the acknowledgement will carry.
    ///
    /// The timestamp is the sender's own, and it is not decoration: it is half
    /// of what every client fingerprints a message by. See [`mc1`].
    ///
    /// [`mc1`]: super::super::mc1
    pub fn send_text(prefix: &[u8; 6], timestamp: u32, text: &str) -> Vec<u8> {
        let mut payload = vec![SEND_TEXT, TEXT_PLAIN, 0];
        payload.extend_from_slice(&timestamp.to_le_bytes());
        payload.extend_from_slice(prefix);
        payload.extend_from_slice(text.as_bytes());
        payload
    }

    /// A message to a channel. Answered with `Ok`, and never with anything
    /// else: a broadcast is not acknowledged by anybody.
    pub fn send_channel_text(channel: u8, timestamp: u32, text: &str) -> Vec<u8> {
        let mut payload = vec![SEND_CHANNEL_TEXT, TEXT_PLAIN, channel];
        payload.extend_from_slice(&timestamp.to_le_bytes());
        payload.extend_from_slice(text.as_bytes());
        payload
    }

    /// What a channel slot holds. Answered with `ChannelInfo`, or an error past
    /// the last slot.
    ///
    /// Nothing in the relay proper asks this: a channel is configured by index,
    /// and the index is what the config names. It is here for the hardware test
    /// that lists what a radio is subscribed to, so that saying something on
    /// the air means naming the channel rather than counting slots.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "only the hardware test lists channels")
    )]
    pub fn get_channel(index: u8) -> Vec<u8> {
        vec![GET_CHANNEL, index]
    }
}

/// A contact the radio keeps, of which a relay wants two things: how to
/// recognize it on the wire, and what to call it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Contact {
    pub public_key: [u8; 32],
    /// The name it advertises.
    pub name: String,
}

impl Contact {
    /// The first six bytes of the key, which is all a message carries of who
    /// sent it.
    pub fn prefix(&self) -> [u8; 6] {
        let mut prefix = [0u8; 6];
        prefix.copy_from_slice(&self.public_key[..6]);
        prefix
    }
}

/// The radio itself, as it answers `APP_START`. It says a great deal more —
/// its key, its position, its radio parameters — and the one thing a relay has
/// any use for is what to call it in a log line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelfInfo {
    pub name: String,
}

/// A direct message, as received.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContactMessage {
    /// The first six bytes of the sender's public key, which is the only thing
    /// said about who sent it.
    pub prefix: [u8; 6],
    /// 0 plain text, 1 a node's console command or its answer, 2 signed.
    pub text_type: u8,
    /// By the sender's clock, and part of the message's fingerprint.
    pub timestamp: u32,
    pub text: String,
}

/// A channel message, which says nothing at all about who sent it: the name
/// travels inside the text, by a convention of the clients.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChannelMessage {
    pub channel: u8,
    pub text_type: u8,
    pub timestamp: u32,
    pub text: String,
}

/// Everything the relay understands of what a radio sends.
#[derive(Clone, Debug, PartialEq)]
pub enum Response {
    Ok,
    Error(u8),
    /// The contact list begins.
    ContactStart,
    Contact(Contact),
    /// And ends, with the latest change among those sent.
    ContactEnd(u32),
    SelfInfo(SelfInfo),
    /// A direct message was taken: the tag its acknowledgement will carry, and
    /// how long the radio suggests waiting for one.
    MessageSent {
        tag: [u8; 4],
        timeout_ms: u32,
    },
    ContactMessage(ContactMessage),
    ChannelMessage(ChannelMessage),
    /// The queue is empty, which is what ends a drain.
    NoMoreMessages,
    /// A channel slot: its index and what it is called, the name empty for a
    /// slot nothing is configured in.
    ChannelInfo {
        index: u8,
        name: String,
    },
    /// Pushed: a direct message of ours was delivered, by the tag it was taken
    /// under.
    Ack([u8; 4]),
    /// Pushed: there are messages to ask for.
    MessagesWaiting,
    /// Pushed: a contact the radio had not heard of before.
    NewContact(Contact),
    /// Pushed: a packet the radio heard, raw and entire, however it was
    /// addressed and whoever it was for. See [`raw`].
    ///
    /// [`raw`]: super::raw
    RxLog {
        snr: f32,
        rssi: i8,
        raw: Vec<u8>,
    },
    /// Anything else, by its code. Most of the protocol lands here, and that
    /// is the point: a relay has no use for a trace or a login, and an
    /// unreadable frame must not stop the ones that follow it.
    Other(u8),
}

impl Response {
    /// Whether the radio sent this on its own rather than to answer a command.
    ///
    /// Which is the only thing keeping the two apart on one stream: a message
    /// arriving while a send is in flight would otherwise be read as the
    /// answer to it.
    pub fn is_push(&self) -> bool {
        matches!(
            self,
            Self::Ack(_) | Self::MessagesWaiting | Self::NewContact(_) | Self::RxLog { .. }
        ) || matches!(self, Self::Other(code) if *code >= 0x80)
    }

    /// Read a payload. [`None`] when it is shorter than what its code says it
    /// is, which is a frame to drop rather than a reason to reconnect.
    pub fn parse(payload: &[u8]) -> Option<Self> {
        let (&code, data) = payload.split_first()?;
        Some(match code {
            0x00 => Self::Ok,
            0x01 => Self::Error(data.first().copied().unwrap_or(0)),
            0x02 => Self::ContactStart,
            0x03 => Self::Contact(contact(data)?),
            0x04 => Self::ContactEnd(u32_at(data, 0).unwrap_or(0)),
            0x05 => Self::SelfInfo(self_info(data)?),
            0x06 => Self::MessageSent {
                tag: bytes_at(data, 1)?,
                timeout_ms: u32_at(data, 5)?,
            },
            0x07 => Self::ContactMessage(contact_message(data, false)?),
            0x08 => Self::ChannelMessage(channel_message(data, false)?),
            0x0a => Self::NoMoreMessages,
            0x12 => Self::ChannelInfo {
                index: *data.first()?,
                name: text_at(data, 1, 32),
            },
            // The same two messages in the newer form, which puts the signal
            // it was heard at in front. Both are still sent, by firmware of
            // different ages.
            0x10 => Self::ContactMessage(contact_message(data, true)?),
            0x11 => Self::ChannelMessage(channel_message(data, true)?),
            0x82 => Self::Ack(bytes_at(data, 0)?),
            0x83 => Self::MessagesWaiting,
            0x88 => Self::RxLog {
                snr: snr(*data.first()?),
                rssi: i8::from_le_bytes([*data.get(1)?]),
                raw: data.get(2..).unwrap_or_default().to_vec(),
            },
            0x8a => Self::NewContact(contact(data)?),
            other => Self::Other(other),
        })
    }
}

fn bytes_at<const N: usize>(data: &[u8], at: usize) -> Option<[u8; N]> {
    data.get(at..at + N)?.try_into().ok()
}

fn u32_at(data: &[u8], at: usize) -> Option<u32> {
    bytes_at(data, at).map(u32::from_le_bytes)
}

/// A string in a fixed field: up to its first zero, with the control
/// characters taken out — a name is written into a Matrix room, and a radio
/// that was never configured can hold anything at all in that field.
fn text_at(data: &[u8], at: usize, len: usize) -> String {
    let field = data.get(at..(at + len).min(data.len())).unwrap_or_default();
    let end = field
        .iter()
        .position(|byte| *byte == 0)
        .unwrap_or(field.len());
    String::from_utf8_lossy(&field[..end])
        .chars()
        .filter(|character| !character.is_control())
        .collect::<String>()
        .trim()
        .to_owned()
}

/// A signal-to-noise ratio as the radio packs it: quarters of a dB.
fn snr(raw: u8) -> f32 {
    f32::from(i8::from_le_bytes([raw])) / 4.0
}

/// The text of a message, past the signature of a signed one.
fn message_text(data: &[u8], at: usize, text_type: u8) -> String {
    let at = if text_type == 2 { at + 4 } else { at };
    String::from_utf8_lossy(data.get(at..).unwrap_or_default()).into_owned()
}

/// A contact: its key, what it is, the path to it, and then the name. Only the
/// first and the last are kept; the offsets of everything in between are what
/// make the name findable.
fn contact(data: &[u8]) -> Option<Contact> {
    if data.len() < 143 {
        return None;
    }
    Some(Contact {
        public_key: bytes_at(data, 0)?,
        name: text_at(data, 99, 32),
    })
}

fn self_info(data: &[u8]) -> Option<SelfInfo> {
    if data.len() < 55 {
        return None;
    }
    Some(SelfInfo {
        name: text_at(data, 57, data.len().saturating_sub(57)),
    })
}

fn contact_message(data: &[u8], newer: bool) -> Option<ContactMessage> {
    // The newer form starts with the signal it was heard at and two reserved
    // bytes; everything after that is laid out the same.
    let at = if newer { 3 } else { 0 };
    if data.len() < at + 12 {
        return None;
    }
    let text_type = data[at + 7];
    Some(ContactMessage {
        prefix: bytes_at(data, at)?,
        text_type,
        timestamp: u32_at(data, at + 8)?,
        text: message_text(data, at + 12, text_type),
    })
}

fn channel_message(data: &[u8], newer: bool) -> Option<ChannelMessage> {
    let at = if newer { 3 } else { 0 };
    if data.len() < at + 7 {
        return None;
    }
    let text_type = data[at + 2];
    Some(ChannelMessage {
        channel: data[at],
        text_type,
        timestamp: u32_at(data, at + 3)?,
        text: message_text(data, at + 7, text_type),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn from_radio(payload: &[u8]) -> Vec<u8> {
        let mut framed = vec![FROM_RADIO];
        framed.extend_from_slice(&u16::try_from(payload.len()).expect("short").to_le_bytes());
        framed.extend_from_slice(payload);
        framed
    }

    /// A stream arrives in whatever pieces the link hands over, and a serial
    /// radio prints its own log in between.
    #[test]
    fn frames_are_split_wherever_the_stream_is_cut() {
        let mut stream = b"[I] boot\r\n".to_vec();
        stream.extend(from_radio(&[0x00]));
        stream.extend(from_radio(&[0x83]));

        let mut parser = FrameParser::new();
        let (first, rest) = stream.split_at(12);
        assert!(parser.feed(first).is_empty(), "half a frame is not a frame");
        assert_eq!(parser.feed(rest), vec![vec![0x00], vec![0x83]]);
    }

    #[test]
    fn a_command_is_framed_for_the_radio() {
        assert_eq!(
            encode(&command::sync_next_message()).expect("it fits"),
            [b'<', 1, 0, 0x0a]
        );
        assert!(encode(&[0; MAX_PAYLOAD + 1]).is_none());
    }

    #[test]
    fn the_commands_are_laid_out_as_the_firmware_reads_them() {
        let start = command::app_start("loratrix");
        assert_eq!(&start[..8], &[1, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(&start[8..], b"loratrix");

        assert_eq!(
            command::send_text(&[1, 2, 3, 4, 5, 6], 0x0102_0304, "hola"),
            [
                2, 0, 0, 4, 3, 2, 1, 1, 2, 3, 4, 5, 6, b'h', b'o', b'l', b'a'
            ]
        );
        assert_eq!(
            command::send_channel_text(4, 1, "hi"),
            [3, 0, 4, 1, 0, 0, 0, b'h', b'i']
        );

        // All of them, and only those changed since.
        assert_eq!(command::get_contacts(0), [4]);
        assert_eq!(command::get_contacts(7), [4, 7, 0, 0, 0]);

        assert_eq!(command::get_channel(2), [0x1f, 2]);
    }

    fn contact_payload(code: u8, name: &str) -> Vec<u8> {
        let mut payload = vec![code];
        payload.extend([0x50; 32]);
        // Kind, flags, and a path length saying there is no path.
        payload.extend([2, 1, 0xff]);
        payload.extend([0; 64]);
        let mut field = [0u8; 32];
        field[..name.len()].copy_from_slice(name.as_bytes());
        payload.extend(field);
        payload.extend(1_795_000_000u32.to_le_bytes());
        payload.extend(43_331_140i32.to_le_bytes());
        payload.extend((-8_463_732i32).to_le_bytes());
        payload.extend(1_795_000_100u32.to_le_bytes());
        payload
    }

    #[test]
    fn a_contact_gives_up_its_name_and_its_prefix() {
        let Some(Response::Contact(contact)) = Response::parse(&contact_payload(0x03, "Faro"))
        else {
            panic!("that is a contact");
        };
        assert_eq!(contact.name, "Faro");
        assert_eq!(contact.prefix(), [0x50; 6]);

        // The same layout, pushed when the radio hears a new one.
        assert!(matches!(
            Response::parse(&contact_payload(0x8a, "Mar")),
            Some(Response::NewContact(contact)) if contact.name == "Mar"
        ));
        // And a contact cut short is not a contact.
        assert_eq!(Response::parse(&contact_payload(0x03, "Faro")[..40]), None);
    }

    #[test]
    fn the_radio_says_what_it_is_called() {
        let mut payload = vec![0x05, 1, 22, 22];
        payload.extend([0x50; 32]);
        payload.extend(43_331_140i32.to_le_bytes());
        payload.extend((-8_463_732i32).to_le_bytes());
        payload.extend([0, 0, 0, 0]);
        payload.extend(869_618u32.to_le_bytes());
        payload.extend(62_500u32.to_le_bytes());
        payload.extend([7, 6]);
        payload.extend(b"Just Testing");

        assert_eq!(
            Response::parse(&payload),
            Some(Response::SelfInfo(SelfInfo {
                name: "Just Testing".to_owned()
            }))
        );
    }

    /// Both forms are in the air at once, sent by firmware of different ages.
    #[test]
    fn messages_read_back_in_either_form() {
        let mut old = vec![0x07, 1, 2, 3, 4, 5, 6, 3, 0];
        old.extend(42u32.to_le_bytes());
        old.extend(b"hola");
        assert_eq!(
            Response::parse(&old),
            Some(Response::ContactMessage(ContactMessage {
                prefix: [1, 2, 3, 4, 5, 6],
                text_type: 0,
                timestamp: 42,
                text: "hola".to_owned(),
            }))
        );

        // Word for word off a real channel, in the newer form: signal first.
        let mut newer = vec![0x11, 0xf6, 0, 0, 2, 10, 0];
        newer.extend(42u32.to_le_bytes());
        newer.extend(b"PVZ CL4: Boa tarde.");
        assert_eq!(
            Response::parse(&newer),
            Some(Response::ChannelMessage(ChannelMessage {
                channel: 2,
                text_type: 0,
                timestamp: 42,
                text: "PVZ CL4: Boa tarde.".to_owned(),
            }))
        );
    }

    /// A room's post is signed: four bytes of whoever wrote it sit between the
    /// header and the text, and reading them as text would put them in Matrix.
    #[test]
    fn a_signed_message_leaves_its_signature_out() {
        let mut signed = vec![0x07, 1, 2, 3, 4, 5, 6, 0, 2];
        signed.extend(42u32.to_le_bytes());
        signed.extend([9, 9, 9, 9]);
        signed.extend(b"firmado");

        let Some(Response::ContactMessage(message)) = Response::parse(&signed) else {
            panic!("that is a direct message");
        };
        assert_eq!(message.text, "firmado");
        assert_eq!(message.text_type, 2);
    }

    #[test]
    fn an_answer_is_told_from_an_arrival() {
        for pushed in [
            Response::MessagesWaiting,
            Response::Ack([1, 2, 3, 4]),
            // Everything else the radio pushes and this program ignores.
            Response::Other(0x80),
            Response::Other(0x8f),
        ] {
            assert!(pushed.is_push(), "{pushed:?} is not an answer to anything");
        }
        for answered in [
            Response::Ok,
            Response::Error(3),
            Response::NoMoreMessages,
            Response::Other(0x0b),
        ] {
            assert!(!answered.is_push(), "{answered:?} answers a command");
        }
    }

    #[test]
    fn a_heard_packet_comes_with_how_well_it_was_heard() {
        let Some(Response::RxLog { snr, rssi, raw }) =
            Response::parse(&[0x88, 0xf6, 0xb5, 0x11, 0x22])
        else {
            panic!("that is a packet the radio heard");
        };
        assert_eq!(snr, -2.5, "quarters of a dB, and it goes below zero");
        assert_eq!(rssi, -75);
        assert_eq!(raw, [0x11, 0x22]);
    }

    #[test]
    fn a_channel_slot_reads_back_by_name() {
        let mut payload = vec![0x12, 1];
        let mut name = [0u8; 32];
        name[..7].copy_from_slice(b"galicia");
        payload.extend(name);
        payload.extend([7; 16]);

        assert_eq!(
            Response::parse(&payload),
            Some(Response::ChannelInfo {
                index: 1,
                name: "galicia".to_owned(),
            })
        );
    }
}
