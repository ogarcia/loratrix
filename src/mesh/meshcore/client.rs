//! One connection to a companion radio: the bytes in and out, and the rule
//! that makes a single stream usable.
//!
//! A MeshCore radio answers one command at a time, in order, on the same
//! stream it pushes arrivals down. Nothing in a frame says which command it
//! answers, so the only thing keeping the two apart is [`Response::is_push`]:
//! what the radio sends on its own goes to whoever is listening for arrivals,
//! and everything else is the answer to the command in flight. A mutex makes
//! sure there is only ever one of those.
//!
//! The reading and writing live in a task of their own, stopped when the
//! client is dropped, which is also how a reconnect leaves nothing behind.

use std::time::Duration;

use anyhow::{Result, bail};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tokio::time::timeout_at;
use tracing::{debug, trace, warn};

use super::protocol::{FrameParser, Response, encode};

/// How long the radio has to answer a command. Generous, because the answer to
/// a send is given once the message is on its way.
pub const ANSWER_TIMEOUT: Duration = Duration::from_secs(10);

/// And how long it has to send every contact it keeps: hundreds of them, one
/// frame each.
pub const CONTACTS_TIMEOUT: Duration = Duration::from_secs(60);

/// What is read from the link at a time.
const READ_BUFFER: usize = 4096;

/// A connected radio.
pub struct Client {
    /// Commands on their way out, framed by the task.
    tx: mpsc::UnboundedSender<Vec<u8>>,
    /// Answers, behind a lock: holding it is what makes one command at a time
    /// true rather than merely intended.
    answers: Mutex<mpsc::UnboundedReceiver<Response>>,
    task: JoinHandle<()>,
}

impl Drop for Client {
    /// Which closes the connection: the task owns the stream.
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Client {
    /// Take over a connected stream, and report where arrivals will come out.
    ///
    /// That receiver closing is how the link going down is noticed: nothing
    /// else reports it, and a radio unplugged says nothing at all.
    pub fn start<S>(stream: S, network: String) -> (Self, mpsc::UnboundedReceiver<Response>)
    where
        S: AsyncRead + AsyncWrite + Send + 'static,
    {
        let (tx, mut outgoing) = mpsc::unbounded_channel::<Vec<u8>>();
        let (answer_tx, answers) = mpsc::unbounded_channel();
        let (push_tx, pushes) = mpsc::unbounded_channel();

        let task = tokio::spawn(async move {
            let (mut reader, mut writer) = tokio::io::split(stream);

            let writing = network.clone();
            let read = async move {
                let mut buffer = vec![0u8; READ_BUFFER];
                let mut parser = FrameParser::new();
                loop {
                    let read = match reader.read(&mut buffer).await {
                        Ok(0) => {
                            debug!(network = %network, "the radio closed the link");
                            return;
                        }
                        Ok(read) => read,
                        Err(error) => {
                            debug!(network = %network, %error, "the link failed while reading");
                            return;
                        }
                    };
                    for frame in parser.feed(&buffer[..read]) {
                        let Some(response) = Response::parse(&frame) else {
                            trace!(
                                network = %network,
                                code = frame.first(),
                                "a frame too short for what it said it was"
                            );
                            continue;
                        };
                        let to = if response.is_push() {
                            &push_tx
                        } else {
                            &answer_tx
                        };
                        // Nobody left to hand it to, which means the backend
                        // has moved on.
                        if to.send(response).is_err() {
                            return;
                        }
                    }
                }
            };

            let write = async move {
                while let Some(command) = outgoing.recv().await {
                    let Some(framed) = encode(&command) else {
                        warn!(network = %writing, len = command.len(), "a command too long to send");
                        continue;
                    };
                    if let Err(error) = writer.write_all(&framed).await {
                        debug!(network = %writing, %error, "the link failed while writing");
                        return;
                    }
                    if let Err(error) = writer.flush().await {
                        debug!(network = %writing, %error, "the link failed while flushing");
                        return;
                    }
                }
            };

            // Whichever half ends takes the link with it; dropping the other
            // closes the channels, which is how the backend finds out.
            tokio::select! {
                () = read => {}
                () = write => {}
            }
        });

        (
            Self {
                tx,
                answers: Mutex::new(answers),
                task,
            },
            pushes,
        )
    }

    /// Send a command and gather what the radio answers, up to and including
    /// the frame `done` recognizes.
    ///
    /// An error frame ends it too, whatever was being waited for: the radio
    /// has refused, and nothing further is coming.
    pub async fn ask(
        &self,
        command: Vec<u8>,
        done: impl Fn(&Response) -> bool,
        within: Duration,
    ) -> Result<Vec<Response>> {
        let mut answers = self.answers.lock().await;
        // Whatever is left of a command given up on is not an answer to this
        // one. Cleared here rather than there, because a timeout may be the
        // radio being slow, and the late answer arrives afterwards.
        while answers.try_recv().is_ok() {}

        if self.tx.send(command).is_err() {
            bail!("the link is closed");
        }

        let deadline = tokio::time::Instant::now() + within;
        let mut gathered = Vec::new();
        loop {
            let answer = match timeout_at(deadline, answers.recv()).await {
                Ok(Some(answer)) => answer,
                Ok(None) => bail!("the link closed while waiting for an answer"),
                Err(_) => bail!("the radio did not answer within {within:?}"),
            };
            let last = done(&answer) || matches!(answer, Response::Error(_));
            gathered.push(answer);
            if last {
                return Ok(gathered);
            }
        }
    }

    /// The same, for a command whose answer is a single frame.
    pub async fn ask_one(
        &self,
        command: Vec<u8>,
        done: impl Fn(&Response) -> bool,
    ) -> Result<Response> {
        let mut answers = self.ask(command, done, ANSWER_TIMEOUT).await?;
        match answers.pop() {
            Some(Response::Error(code)) => bail!("the radio refused it with error {code}"),
            Some(answer) => Ok(answer),
            None => bail!("the radio answered nothing"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mesh::meshcore::protocol::command;

    /// A radio at the other end of a pipe, which is as much of one as any of
    /// this needs: it speaks frames.
    fn radio() -> (
        Client,
        mpsc::UnboundedReceiver<Response>,
        tokio::io::DuplexStream,
    ) {
        let (ours, theirs) = tokio::io::duplex(4096);
        let (client, pushes) = Client::start(ours, "mc".to_owned());
        (client, pushes, theirs)
    }

    fn framed(payload: &[u8]) -> Vec<u8> {
        let mut frame = vec![b'>'];
        frame.extend_from_slice(&u16::try_from(payload.len()).expect("short").to_le_bytes());
        frame.extend_from_slice(payload);
        frame
    }

    #[tokio::test]
    async fn an_answer_goes_to_whoever_asked() {
        let (client, _pushes, mut radio) = radio();

        let asking = tokio::spawn(async move {
            client
                .ask_one(command::sync_next_message(), |answer| {
                    matches!(answer, Response::NoMoreMessages)
                })
                .await
        });

        let mut sent = [0u8; 4];
        radio.read_exact(&mut sent).await.expect("the command");
        assert_eq!(sent, [b'<', 1, 0, 0x0a]);
        radio.write_all(&framed(&[0x0a])).await.expect("answering");

        assert!(matches!(
            asking.await.expect("the task"),
            Ok(Response::NoMoreMessages)
        ));
    }

    /// The point of the whole arrangement: a message arriving mid-command is
    /// not the answer to it.
    #[tokio::test]
    async fn an_arrival_does_not_answer_a_command() {
        let (client, mut pushes, mut radio) = radio();

        let asking = tokio::spawn(async move {
            client
                .ask_one(command::sync_next_message(), |answer| {
                    matches!(answer, Response::NoMoreMessages)
                })
                .await
        });

        let mut sent = [0u8; 4];
        radio.read_exact(&mut sent).await.expect("the command");
        // Pushed first, answered second.
        radio.write_all(&framed(&[0x83])).await.expect("pushing");
        radio.write_all(&framed(&[0x0a])).await.expect("answering");

        assert!(matches!(
            asking.await.expect("the task"),
            Ok(Response::NoMoreMessages)
        ));
        assert_eq!(pushes.recv().await, Some(Response::MessagesWaiting));
    }

    #[tokio::test]
    async fn a_refusal_is_an_error_rather_than_a_wait() {
        let (client, _pushes, mut radio) = radio();

        let asking = tokio::spawn(async move {
            client
                .ask_one(command::sync_next_message(), |answer| {
                    matches!(answer, Response::NoMoreMessages)
                })
                .await
        });

        let mut sent = [0u8; 4];
        radio.read_exact(&mut sent).await.expect("the command");
        radio
            .write_all(&framed(&[0x01, 7]))
            .await
            .expect("refusing");

        assert!(asking.await.expect("the task").is_err());
    }

    /// A radio unplugged says nothing. The arrivals closing is the only
    /// notice there is, and it is what starts a reconnect.
    #[tokio::test]
    async fn a_dropped_link_closes_the_arrivals() {
        let (_client, mut pushes, radio) = radio();
        drop(radio);

        assert_eq!(pushes.recv().await, None);
    }
}
