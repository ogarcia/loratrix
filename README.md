# loratrix

A minimal relay between LoRa mesh networks and Matrix rooms. It bridges
**Meshtastic** and **MeshCore** — either one, or both at the same time — and
does nothing else: no plugins, no database, no maps, no telemetry.

It exists because the relay it replaces, the Python
[meshtastic-matrix-relay](https://github.com/jeremiah-k/meshtastic-matrix-relay),
carries 42k lines of source and 90-180 MB of RSS to do a job that needs neither.

## Status

Complete for what it set out to be: both backends and the Matrix side are
implemented and tested, over TCP and serial. BLE is the one transport still
missing, and encrypted Matrix rooms the one feature.

Verified against real radios and a real homeserver, not only against tests: the
MeshCore handshake and its 350 contacts, the Meshtastic session and its 200
nodes, a message sent to a LoRa channel that a stranger answered, that answer
arriving back and being parsed, and 80 real Matrix events read.

## What it does

- Bidirectional relay between mesh channels and Matrix rooms, mapped 1:1.
- Several mesh networks in one process, Meshtastic and MeshCore mixed freely.
- A Matrix room may carry more than one route, which also bridges those meshes
  to each other.
- Optional DM inbox: direct messages sent to the relay's node are mirrored into
  a Matrix room, and replying to one there answers the person who wrote it, with
  a reaction saying whether it arrived.
- Duplicate and echo suppression, so bridged meshes do not loop.
- Replies: answering a message in Matrix reaches the mesh as a reply to that
  message, in whichever way the protocol there expresses one.
- Reactions travel both ways: from either mesh into Matrix, as a reaction where
  that says the truth and as an emote where it would not, and from Matrix back
  out as a Meshtastic tapback or a MeshCore reaction, on the message it names.
- On MeshCore, a broadcast is marked with the repeaters overheard carrying it,
  which is the nearest thing that protocol has to a delivery report.

Deliberately out of scope: media, plugins and message history.

End-to-end encrypted Matrix rooms are **not** supported yet. The Matrix side sits
behind a five-method trait so an implementation backed by `matrix-sdk` can be
added behind the `e2ee` feature without touching the rest.

## Build

```sh
cargo build --release
```

What ships is a **static musl binary**: one file that brings its own libc and
needs nothing installed to run, which is the point on a router or an SBC.

```sh
rustup target add x86_64-unknown-linux-musl
cargo build --release --target x86_64-unknown-linux-musl
```

That comes to about 6.4 MB. Building it needs `musl-tools` on the host, because
rustls brings aws-lc-rs as its crypto provider and that compiles C of its own,
with `cc` rather than cmake.

Cargo features:

| Feature      | Default | Effect                                          |
| ------------ | ------- | ----------------------------------------------- |
| `meshtastic` | yes     | Meshtastic backend                              |
| `meshcore`   | yes     | MeshCore backend                                |
| `ble`        | no      | Bluetooth Low Energy, on Meshtastic             |
| `e2ee`       | no      | Reserved for Matrix end-to-end encryption       |

At least one backend is required; a build with neither is refused at compile
time. To build only what you use:

```sh
cargo build --release --no-default-features --features meshcore
```

## Container

```sh
podman build -t loratrix .
podman run --rm --volume ~/.config/loratrix:/etc/loratrix:ro ghcr.io/ogarcia/loratrix
```

The image is Alpine with the static binary and a CA store, running as uid 1000,
and it reads `$LORATRIX_CONFIG`, which the image points at
`/etc/loratrix/config.toml`. BLE is left out of it: the radios are reached over
TCP, and BLE would drag a C dependency into an image that has no need for one.

CI compiles the binary for amd64 and arm64 and the image build reuses those
artifacts rather than compiling again, which is what
`--build-arg BINARY_SOURCE=prebuilt` selects. An ordinary local build compiles in
the image and needs no `dist/`.

## Configure

Copy `config.example.toml` to `~/.config/loratrix/config.toml` and edit it. Then
check what the relay understood before starting it:

```sh
loratrix --check
```

```text
room !bridge:example.org  (bridged: messages are also forwarded between these meshes)
  <-> lora channel 1 [meshtastic, 233 B payload, 2s min gap]
  <-> mc channel 1 [meshcore, 160 B payload, 2s min gap]
room !general:example.org
  <-> lora channel 0 [meshtastic, 233 B payload, 2s min gap]
room !dm:example.org <-- lora direct messages (reply to one to answer it)
room !dm:example.org <-- mc direct messages (reply to one to answer it)
```

Logging follows `RUST_LOG`, for example `RUST_LOG=loratrix=debug`.

## The two protocols are not symmetric

Worth knowing, because it shows up in the output:

- **Meshtastic** packets carry the sender's node number, resolved to a name
  against the radio's node database. That database only covers nodes the radio
  already knew when the relay connected, so a node that turns up afterwards is
  learnt from the `NODEINFO_APP` packet it announces itself with.

  Until one arrives — or for a radio whose names were never configured, which
  reports them empty — the node is named the way the phone app names it: the
  address as the long name and its last four hex digits as the short one, so
  `!adb2c99a` and `c99a`. Both are filled rather than left blank because a prefix
  template asks for them by name, and `[{short}/{long}]` against empty ones
  renders as `[/]`, which looks like a broken relay rather than a nameless node.
  A real name always wins, one field at a time.
- **MeshCore** channel messages carry no sender identity at all. Every client
  makes up for that by writing the name into the text, as `NAME: MESSAGE`, so
  that is where the relay recovers it from — the first `": "` is the one the
  client wrote, and everything after it was typed by a person. A message that
  does not follow the convention keeps its text whole and shows
  `unknown_sender_name` instead. MeshCore *direct* messages do carry identity, as
  a six-byte public-key prefix resolved against the contact list.

  So `EA1HYZ 📟: hola` on a MeshCore channel reaches Matrix as
  `[EA1HYZ 📟/mc]: hola`, which is what a Meshtastic message looks like too.

This is also why echo suppression is content-based rather than sender-based, and
why every prefix template comes in three: a general one and a per-protocol
override that wins where it is set. Meshtastic carries a short name as well as a
long one, so `[{short}/{long}]` is worth writing there and meaningless on
MeshCore. `{name}` is the placeholder that is never left blank.

A radio, either kind, accepts **one connection at a time**, so while the relay is
attached nothing else can be. If you want to keep using a phone app against the
same radio, put a multiplexer in front of it — for MeshCore,
[coresplitter](https://github.com/ogarcia/coresplitter) does exactly that — and
point `transport` at the multiplexer instead.

## How far a broadcast travelled

Nothing acknowledges a message sent to a channel. The radio says it accepted it
and that is the end of the protocol's account — a MeshCore radio does not even
report when it transmits. So the question "did anyone repeat that?" has no
answer to ask for, only one to overhear.

What the relay does on MeshCore is listen. A repeater passing the message on
transmits it again, and the radio hears that, with the repeater's hash appended
to the path. For twelve seconds after a broadcast, channel packets that have
been through at least one repeater are collected and grouped by payload
fingerprint — which works because repeaters dedupe a flood by hashing the
payload with the path excluded, so those bytes stay put while the path grows.

The result is marked on the Matrix message that caused it:

| Mark | Means |
| ---- | ----- |
| 📡📡 | Two repeaters were heard carrying it. |
| 📭   | It was heard going out and no repeater carried it. |
| none | It could not be told apart from other traffic. |

One dish per repeater rather than a number, because a client draws a reaction
with a count of who sent it beside the key. Every reaction here comes from the
one relay account, so that count is always 1, and `📡 2` beside it reads as
`📡 2 1`. A radio hears the repeaters within range of it, which is a handful;
past ten the mark says `📡…📡+`, meaning at least that many, and the log has the
figure.

**This is an observation, not a confirmation**, and it is deliberately quiet
when it cannot be sure. Nothing names a broadcast, so which echo is ours is
inferred, and only where the inference is safe: exactly one message heard being
repeated, and no other broadcast of ours sharing the air. Two messages in flight
and an echo belongs to either, so neither claims it, and nothing is marked.

Two further limits, both the mesh's rather than the relay's. Some repeaters
forward a packet without updating its path, and those cannot be counted at all.
And a repeater out of earshot of this radio is one whose work is invisible here,
however well it served everyone else. The count is what *this* radio heard,
never what the mesh did.

Meshtastic has none of this: its radios do not report the packets they merely
overhear, so a broadcast there is marked with nothing.

## Watching what is actually on the air

MeshCore gives no account of what becomes of a message once it is sent. A
channel broadcast is answered by nothing, and the radio reports only that it
accepted it — so "did anyone repeat that?" has no direct answer.

What the firmware does offer is a record of **every packet its radio hears**,
whoever it was for. The relay logs those on a target of its own:

```sh
RUST_LOG=loratrix=info,loratrix::rf=trace loratrix
```

```text
TRACE loratrix::rf: rf network=mc route=Flood payload=GroupText hops=0
      path= packet=3f2a9c01 snr=11.5 rssi=-78 bytes=42
TRACE loratrix::rf: rf network=mc route=Flood payload=GroupText hops=1
      path=a3 packet=3f2a9c01 snr=8.25 rssi=-91 bytes=42
```

Those two lines are one message: the same `packet` fingerprint, heard first
direct from its sender and then again a couple of seconds later with repeater
`a3` appended to its path. That is how far it travelled, and reading it off the
air is the only way to know.

The payload of a message is encrypted and stays that way; `packet` is a hash of
those bytes, which is enough to recognize the same packet across the hops that
repeat it without reading any of it.

It is a line per packet, so on a busy mesh it is a lot of lines — hence the
separate target, which keeps it out of an ordinary `loratrix=debug`. Meshtastic
has no equivalent here; this is MeshCore only.

## Replies are two conventions, not one feature

Answer a message in Matrix and the answer reaches the mesh as an answer. What
that means differs by protocol, in the same way sender identity does.

- **Meshtastic** has a field for it. The packet carries the id of the one it
  replies to, and it costs the text nothing.
- **MeshCore** has no such field, so its clients do what they already do with
  the sender's name and write it into the text:

  ```text
  ALICE: Hola a todos
  BOB: @[ALICE] Hola Alice
  ```

  Which points at the person rather than at the message, that being all the
  protocol says. It also spends payload, so the marker is counted before the
  text is cut to fit — otherwise a reply would lose exactly the room the marker
  takes.

Tying the two together needs a memory of which mesh message each Matrix event
is. It is held in memory, keyed by event *and network* — one event bridged to
two meshes is two different messages — and entries expire after
`reply_window_secs`, twelve hours by default. Reading one does not remove it: a
message may be answered many times.

Answering something the relay no longer remembers, or that never reached that
mesh, is not an error. The message is delivered plainly, without its thread.

Matrix clients also quote the original into the body of a reply, as `> <@user>`
lines. That fallback is dropped before the text goes out, because on a payload
of a couple of hundred bytes the quote is charged against the answer.

The other direction — a reply written on the mesh arriving in Matrix as a rich
reply — is not implemented.

### Answering a direct message

The same mechanism is what makes a DM inbox answerable. Reply to a mirrored
direct message and the answer goes back to the person who wrote it, over the
network they wrote from, prefixed with `matrix_to_dm_prefix` so the node at the
other end knows which member of the room answered.

**Only a reply can be delivered.** An inbox holds everybody's direct messages
mixed together, so a line written on its own has no recipient that could be
worked out, and it is dropped. Guessing at the last person to speak would send
somebody's private answer to the wrong person, which is a worse failure than not
sending it.

Nothing is posted in the room when an answer cannot be delivered — because the
event is older than the window, or from before a restart. That goes to the log
as a warning and nowhere else.

Direct messages stay out of the log in both directions: the lines carry who,
where and how many bytes, never the text. A log outlives the room a private
message was meant for.

### Reactions, and why they are not always reactions

Meshtastic has tapbacks: a thumbs-up on a message is an ordinary text packet
with `emoji` set and `reply_id` naming what it is about.

MeshCore has no such thing in the protocol, and its clients do what they already
do for the sender's name and for replies — put it in the text:

```text
@[ALICE]😂
tdrfsa84
```

the person who wrote the message, the emoji, and a fingerprint of the message
itself: the first forty bits of `SHA-256(text ‖ timestamp)` in Crockford's
base32. Everybody on the channel has the text and the timestamp, so everybody
computes the same eight characters, which is what lets a reaction name one
message rather than a person. Within a direct message the marker is dropped and
the emoji and the fingerprint travel alone.

That is the convention of **MeshCore One**, the Apple client. Others exist —
`meshcore-open` sends an index into an emoji table of its own — and are read as
the plain text they are until one turns up on the air here.

Relaying one **as** a Matrix reaction is only honest in a direct message. A
reaction there is identified by who sent it, what it is on and what it says, and
every reaction the relay posts comes from the relay's own account. On a channel
that breaks twice over: two people sending 👍 collapse into a single reaction,
and the room shows the relay reacting rather than either of them. Bridges that
get this right register as an appservice and puppet one Matrix user per node,
which is a different kind of program from this one.

So it depends on where:

- **In a channel**, an emote — `Bob reacted 👍 to "llego en 10 min"`. It says who
  and what, and reads the same in every client. The quote is an excerpt, forty
  characters and an ellipsis, because a whole message under every thumbs-up is
  noise.
- **In a DM inbox**, a real `m.reaction` on the mirrored message. A direct
  message has two ends, so there is only one person the reaction could be from
  and nothing is lost. That includes reacting to an answer *you* wrote from
  Matrix.

A reaction to something the relay no longer remembers — older than the window,
or from before it started — is relayed as `Bob reacted 👍 to an earlier message`.
Which message cannot be said, but that somebody reacted can, and a room that
shows nothing at all makes the mesh look quieter than it is. Reactions are not
fanned out to other meshes — spending LoRa airtime on a thumbs-up is not worth
it, and the convention does not exist on the other side.

One consequence worth knowing: duplicate suppression keys a reaction on what it
is about *and who sent it*, not just its text. Two people agreeing with the same
message inside the window would otherwise look like the same message twice.

#### And back the other way

A reaction written in Matrix goes out as whatever that mesh calls one: a tapback
on Meshtastic, the MC1 convention on MeshCore. It lands on the message it names
— including on something relayed *from* Matrix, since the relay knows the
fingerprint of what it sent — and in a DM inbox it goes back to the person whose
message it is on, the same way an answer written there does.

This direction is less forgiving than the other, and deliberately so. A mesh
reaction that cannot be placed is still said in Matrix, where a line of text
costs nothing. One going out is dropped instead, with the reason in the log at
`debug`, when:

- the message is older than the reply window, or from before a restart, so
  there is nothing on the mesh to name;
- the annotation is not an emoji — Matrix allows any short string, and `lol`
  would reach a MeshCore channel as a line of text no client reads as a
  reaction;
- the message was sent on MeshCore by somebody whose name could not be
  recovered, because the convention writes the reaction against that name;
- or it is in a DM inbox on something that is not somebody's direct message,
  which names nobody to send it to.

Spending the payload of a real message on `alice reacted 👍` is the one thing
not done here. A reaction either arrives as a reaction or stays in Matrix.

Who reacted survives only as far as the protocol carries it. A MeshCore
reaction is text, so it goes out behind the same prefix as any other message
and the channel sees the name. A Meshtastic tapback carries the node number of
whoever transmitted it, which is this relay's — so the mesh shows the relay
reacting, the mirror image of what Matrix shows for a channel reaction coming
the other way, and for the same reason: one account standing in for everybody
behind it.

### Whether it arrived

A direct message is the one thing here that can be confirmed, because it is the
only one addressed to a node that answers. Both protocols acknowledge one, so
the answer is marked in Matrix with a reaction on the message you wrote:

| Mark | Means |
| ---- | ----- |
| ✓    | The far node acknowledged it. |
| ⚠    | Nobody acknowledged it, or the mesh said it could not be delivered. |

A channel message gets no mark. A broadcast has no single recipient to answer
it, and asking a whole channel to acknowledge would have every hearer reply at
once — which is also why `want_ack` is set on direct messages only.

How long to wait before giving up is the radio's call where the protocol makes
one: MeshCore suggests a timeout per message and it is honoured. Meshtastic
offers no such figure, so it waits 30 seconds, the firmware's own retransmission
budget. A refusal from the mesh is marked as soon as it arrives rather than at
the end of the wait, and a link that drops with an answer still in flight marks
it at once rather than leaving it hanging.

### The bell inside the text

A Meshtastic node with `canned_message.send_bell` set appends an ASCII BEL to
every predefined message it sends, and `detection_sensor.send_bell` does the
same for a sensor alarm. It is not decoration: the receiving firmware scans the
payload for that byte (`MeshService::isAlertPayload`) and sounds its buzzer or
vibrates where `external_notification.alert_bell*` asks it to. `alert_message`
sounds for any message at all, so the bell is how one message says *this one is
worth a noise*.

The marker travels inside the text, with no field of its own, so anything that
does not know about it carries a control character around in the middle of
somebody's sentence. Relayed here it becomes a mark that reads the same
everywhere:

```text
Recibido 🔔
```

One mark, at the end, however many bells came and wherever they sat — a message
is an alert or it is not. Nothing goes the other way: a 🔔 written in Matrix is
an emoji, and spending a payload byte on turning it into an alarm is a decision
for whoever is holding the radio.

## A hop limit of zero is not a default

Meshtastic packets carry a hop limit: how many times another node may repeat them.
Zero is a legal value and it means *nobody repeats this*, so the message reaches
whatever is in earshot of the radio and stops there.

The firmware fills the field in for a client that left it empty, but only under one
condition:

```c
if (src == RX_SRC_USER && p->want_ack && p->hop_limit == 0)
    p->hop_limit = Default::getConfiguredOrDefaultHopLimit(config.lora.hop_limit);
```

A channel broadcast asks for no acknowledgement, so it does not qualify. The relay
therefore sets the limit itself, to whatever the radio reports in its own LoRa
config — the reference Python client does the same — and falls back to the
firmware's default of three where that is zero or above the ceiling of seven.

Worth knowing because of how it fails: the radio accepts the packet, queues it,
reports no error, and the relay logs a successful send. Everything looks right and
nothing is heard beyond the first hop.

## Homeservers do not all filter

The relay asks `/sync` for the bridged rooms only, messages and reactions only,
and no history on the first request. Where that is honoured it saves a lot of traffic.

It is not always honoured. conduwuit ignores `/sync` filters entirely, inline or
registered alike, and answers with the last ten events of every joined room. So
the filter is treated as an optimization and never as a guarantee: starting from
now rather than from history, and relaying only bridged rooms, are both enforced
in the relay. Without that, every restart would read the tail of each room out
over the mesh.

## Development

Activate the pre-commit hook once per clone; it enforces `cargo fmt` and
`cargo clippy`:

```sh
git config core.hooksPath .githooks
```

Any change to the feature flags should be checked against the whole matrix, not
just the default build:

```sh
cargo test --all-features
cargo test --no-default-features --features meshtastic
cargo test --no-default-features --features meshcore
```

### Checks that need hardware

Some things only a radio or a homeserver can answer, so those tests are ignored by
default and skip themselves when told nothing to talk to. They only listen, and
cost no airtime:

```sh
LORATRIX_MESHCORE_HOST=192.0.2.161 \
LORATRIX_MESHTASTIC_HOST=192.0.2.41 \
LORATRIX_MATRIX_CREDENTIALS=credentials.json \
LORATRIX_MATRIX_ROOMS='!one,!two' \
  cargo test --all-features -- --ignored --nocapture
```

`LORATRIX_MESHCORE_PORT` and `LORATRIX_MESHTASTIC_PORT` say where to look when
it is not the standard port, which it often is not: a radio serves few clients
at once — a MeshCore node serves exactly one — so anything already relaying has
the radio to itself, and a test has to be pointed at whatever is fronting it
instead. Two clients wanting the same MeshCore radio does not look like an
error, either: the handshake succeeds, the radio answers, and the link drops a
second later.

`LORATRIX_MATRIX_HISTORY=6` additionally parses real events the rooms already
hold, which is what catches a homeserver whose JSON is not the shape we expect.

One test does transmit, and stays quiet unless told exactly what to say — on a
real mesh, real people read it:

```sh
LORATRIX_MESHCORE_HOST=192.0.2.161 LORATRIX_MESHCORE_CHANNEL=GALICIA \
LORATRIX_MESHCORE_SEND='Hello folks' \
  cargo test --all-features -- --ignored --nocapture sends_to
```

Without `LORATRIX_MESHCORE_SEND` it lists the channels the radio is subscribed
to and stops, which is how to find out what to name.

