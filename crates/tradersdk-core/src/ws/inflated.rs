//! The permessage-deflate extension (RFC 7692) for what a server sends.
//!
//! The WebSocket library does not know the extension. So compressed messages are
//! unpacked below it, and it sees ordinary frames. What the client sends stays
//! uncompressed, which the extension allows.

use super::MAX_UNPACKED;
use flate2::{Decompress, FlushDecompress, Status};
use std::io::{Error, Result};
use std::pin::Pin;
use std::task::{ready, Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// The extension as the handshake names it.
pub(super) const OFFER: &str = "permessage-deflate";

/// The largest answer to a handshake that is searched for the extension.
const MAX_HEAD: usize = 64 << 10;
/// A sender leaves these bytes out at the end of every message.
const TAIL: [u8; 4] = [0x00, 0x00, 0xff, 0xff];

const LAST: u8 = 0x80;
const COMPRESSED: u8 = 0x40;
const CONTROL: u8 = 0x08;
const MASKED: u8 = 0x80;

/// A stream whose compressed messages are unpacked on the way to the reader.
pub(super) struct Inflated<S> {
    stream: S,
    /// `None` when the extension was not offered: everything passes as it is.
    inflater: Option<Inflater>,
    /// Bytes for the reader, and how many of them it has.
    ready: Vec<u8>,
    given: usize,
    /// What went wrong behind these bytes.
    failed: Option<Error>,
}

impl<S> Inflated<S> {
    pub(super) fn new(stream: S, offered: bool) -> Self {
        Self {
            stream,
            inflater: offered.then(Inflater::new),
            ready: Vec::new(),
            given: 0,
            failed: None,
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Inflated<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<Result<()>> {
        let this = self.get_mut();
        let Some(inflater) = &mut this.inflater else {
            return Pin::new(&mut this.stream).poll_read(cx, buf);
        };
        while this.given == this.ready.len() {
            if let Some(error) = this.failed.take() {
                return Poll::Ready(Err(error));
            }
            this.ready.clear();
            this.given = 0;
            let mut space = [0; 8 << 10];
            let mut arrived = ReadBuf::new(&mut space);
            ready!(Pin::new(&mut this.stream).poll_read(cx, &mut arrived))?;
            if arrived.filled().is_empty() {
                return Poll::Ready(Ok(()));
            }
            this.failed = inflater.push(arrived.filled(), &mut this.ready).err();
        }
        let rest = &this.ready[this.given..];
        let size = rest.len().min(buf.remaining());
        buf.put_slice(&rest[..size]);
        this.given += size;
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Inflated<S> {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write(cx, bytes)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }
}

/// Where the reading of the server's bytes is.
enum State {
    /// In the answer to the handshake, which is kept until it is complete.
    Head(Vec<u8>),
    /// Behind the answer of a server that does not use the extension.
    Plain,
    /// In the header of a frame.
    Header(Vec<u8>),
    /// In a frame that passes as it is; so many bytes are left.
    Pass(u64),
    /// In a frame of a compressed message.
    Packed { left: usize, last: bool },
}

/// Turns the bytes of a server into the bytes of one that does not compress.
struct Inflater {
    state: State,
    /// The kind of the compressed message that has begun and not ended.
    message: Option<u8>,
    packed: Vec<u8>,
    text: Vec<u8>,
    inflate: Decompress,
    /// A message may refer to the text of the messages before it.
    keeps_window: bool,
}

impl Inflater {
    fn new() -> Self {
        Self {
            state: State::Head(Vec::new()),
            message: None,
            packed: Vec::new(),
            text: Vec::new(),
            inflate: Decompress::new(false),
            keeps_window: true,
        }
    }

    fn push(&mut self, mut bytes: &[u8], out: &mut Vec<u8>) -> Result<()> {
        while !bytes.is_empty() {
            match &mut self.state {
                State::Head(head) => {
                    let known = head.len();
                    head.extend_from_slice(bytes);
                    let from = known.saturating_sub(3);
                    let end = head[from..].windows(4).position(|end| end == b"\r\n\r\n");
                    let Some(end) = end.map(|end| from + end + 4) else {
                        out.extend_from_slice(bytes);
                        if head.len() > MAX_HEAD {
                            self.state = State::Plain;
                        }
                        return Ok(());
                    };
                    let agreed = agreed(&head[..end]);
                    out.extend_from_slice(&bytes[..end - known]);
                    bytes = &bytes[end - known..];
                    self.state = match agreed {
                        Some(keeps_window) => {
                            self.keeps_window = keeps_window;
                            State::Header(Vec::new())
                        }
                        None => State::Plain,
                    };
                }
                State::Plain => {
                    out.extend_from_slice(bytes);
                    return Ok(());
                }
                State::Header(header) => {
                    header.push(bytes[0]);
                    bytes = &bytes[1..];
                    if let Some(length) = payload_length(header) {
                        let header = std::mem::take(header);
                        self.state = self.begin(&header, length, out)?;
                    }
                }
                State::Pass(left) => {
                    let size = usize::try_from(*left).map_or(bytes.len(), |n| n.min(bytes.len()));
                    out.extend_from_slice(&bytes[..size]);
                    bytes = &bytes[size..];
                    *left -= size as u64;
                }
                State::Packed { left, .. } => {
                    let size = bytes.len().min(*left);
                    self.packed.extend_from_slice(&bytes[..size]);
                    bytes = &bytes[size..];
                    *left -= size;
                }
            }
            // A frame may be empty, so its end is looked for here.
            match self.state {
                State::Pass(0) => self.state = State::Header(Vec::new()),
                State::Packed { left: 0, last } => {
                    if last {
                        self.unpack(out)?;
                    }
                    self.state = State::Header(Vec::new());
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// What to do with the frame that has this header.
    fn begin(&mut self, header: &[u8], length: u64, out: &mut Vec<u8>) -> Result<State> {
        let (first, kind) = (header[0], header[0] & 0x0f);
        if header[1] & MASKED != 0 {
            return Err(Error::other("the server sent a masked frame"));
        }
        let compressed = first & COMPRESSED != 0;
        let packed = match self.message {
            _ if kind & CONTROL != 0 => false,
            Some(_) if kind != 0 || compressed => {
                return Err(Error::other("a message began inside another one"));
            }
            Some(_) => true,
            None => compressed && kind != 0,
        };
        if !packed {
            // The library refuses what is wrong here.
            out.extend_from_slice(header);
            return Ok(State::Pass(length));
        }
        if length > MAX_UNPACKED - self.packed.len() as u64 {
            return Err(too_large());
        }
        self.message = self.message.or(Some(kind));
        Ok(State::Packed {
            left: length as usize,
            last: first & LAST != 0,
        })
    }

    /// Hand on the collected message as one frame.
    fn unpack(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.packed.extend_from_slice(&TAIL);
        self.text.clear();
        let mut rest = &self.packed[..];
        loop {
            if self.text.len() == self.text.capacity() {
                self.text.reserve(16 << 10);
            }
            let (taken, given) = (self.inflate.total_in(), self.text.len());
            let status = self
                .inflate
                .decompress_vec(rest, &mut self.text, FlushDecompress::Sync)
                .map_err(|_| broken())?;
            let taken = (self.inflate.total_in() - taken) as usize;
            rest = &rest[taken..];
            if self.text.len() as u64 > MAX_UNPACKED {
                return Err(too_large());
            }
            if status == Status::StreamEnd {
                // The sender has ended its stream, and the next message begins a
                // new one. Only an empty block may follow.
                if rest.len() > TAIL.len() + 1 {
                    return Err(broken());
                }
                self.inflate.reset(false);
                break;
            }
            if rest.is_empty() && self.text.len() < self.text.capacity() {
                break;
            }
            if taken == 0 && self.text.len() == given {
                return Err(broken());
            }
        }
        if !self.keeps_window {
            self.inflate.reset(false);
        }
        self.packed.clear();
        let kind = self.message.take().unwrap_or_default();
        out.push(LAST | kind);
        match self.text.len() {
            short @ 0..=125 => out.push(short as u8),
            middle @ 126..=0xffff => {
                out.push(126);
                out.extend_from_slice(&(middle as u16).to_be_bytes());
            }
            long => {
                out.push(127);
                out.extend_from_slice(&(long as u64).to_be_bytes());
            }
        }
        out.extend_from_slice(&self.text);
        Ok(())
    }
}

fn broken() -> Error {
    Error::other("cannot unpack a message")
}

fn too_large() -> Error {
    Error::other("cannot unpack a message: larger than 64 MiB")
}

/// The length of a frame, or `None` while its header is not complete.
fn payload_length(header: &[u8]) -> Option<u64> {
    let [_, length, more @ ..] = header else {
        return None;
    };
    match length & !MASKED {
        126 => Some(u16::from_be_bytes(more.try_into().ok()?).into()),
        127 => Some(u64::from_be_bytes(more.try_into().ok()?)),
        short => Some(short.into()),
    }
}

/// Whether the answer to the handshake accepts the extension, and then whether
/// the messages share one window.
fn agreed(head: &[u8]) -> Option<bool> {
    let head = String::from_utf8_lossy(head).to_ascii_lowercase();
    let mut lines = head.split("\r\n");
    if lines.next()?.split(' ').nth(1) != Some("101") {
        return None;
    }
    lines
        .filter_map(|line| line.split_once(':'))
        .filter(|(name, _)| name.trim() == "sec-websocket-extensions")
        .flat_map(|(_, value)| value.split(','))
        .find_map(|extension| {
            let mut words = extension.split(';').map(str::trim);
            (words.next() == Some(OFFER))
                .then(|| !words.any(|word| word == "server_no_context_takeover"))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{Compress, Compression, FlushCompress};

    const TEXT: u8 = 0x1;

    fn answer(extensions: &str) -> Vec<u8> {
        format!("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n{extensions}\r\n")
            .into_bytes()
    }

    fn frame(first: u8, payload: &[u8]) -> Vec<u8> {
        let mut frame = vec![first];
        match payload.len() {
            short @ 0..=125 => frame.push(short as u8),
            middle @ 126..=0xffff => {
                frame.push(126);
                frame.extend((middle as u16).to_be_bytes());
            }
            long => {
                frame.push(127);
                frame.extend((long as u64).to_be_bytes());
            }
        }
        frame.extend(payload);
        frame
    }

    fn pack(compress: &mut Compress, text: &[u8]) -> Vec<u8> {
        let mut packed = Vec::with_capacity(text.len() + 1024);
        compress
            .compress_vec(text, &mut packed, FlushCompress::Sync)
            .unwrap();
        assert!(packed.ends_with(&TAIL));
        packed.truncate(packed.len() - TAIL.len());
        packed
    }

    fn compress() -> Compress {
        Compress::new(Compression::fast(), false)
    }

    /// What the reader gets when the bytes come in pieces of `step`.
    fn read(bytes: &[u8], step: usize) -> Result<Vec<u8>> {
        let mut inflater = Inflater::new();
        let mut out = Vec::new();
        for piece in bytes.chunks(step) {
            inflater.push(piece, &mut out)?;
        }
        Ok(out)
    }

    fn accepted() -> Vec<u8> {
        answer("Sec-WebSocket-Extensions: permessage-deflate\r\n")
    }

    #[test]
    fn the_examples_of_the_standard_unpack() {
        let hello = frame(LAST | TEXT, b"Hello");
        for messages in [
            // One frame.
            &[&[0xc1, 0x07, 0xf2, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00][..]][..],
            // A block without compression.
            &[&[
                0xc1, 0x0b, 0x00, 0x05, 0x00, 0xfa, 0xff, 0x48, 0x65, 0x6c, 0x6c, 0x6f, 0x00,
            ]],
            // Two blocks in one message.
            &[&[
                0xc1, 0x0d, 0xf2, 0x48, 0x05, 0x00, 0x00, 0x00, 0xff, 0xff, 0xca, 0xc9, 0xc9, 0x07,
                0x00,
            ]],
            // The last block says so, and another message follows.
            &[
                &[0xc1, 0x08, 0xf3, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00, 0x00],
                &[0xc1, 0x07, 0xf2, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00],
            ],
            // The second message refers to the first.
            &[
                &[0xc1, 0x07, 0xf2, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00],
                &[0xc1, 0x05, 0xf2, 0x00, 0x11, 0x00, 0x00],
            ],
        ] {
            let bytes = [accepted(), messages.concat()].concat();
            let expected = [accepted(), hello.repeat(messages.len())].concat();
            for step in [1, 3, bytes.len()] {
                assert_eq!(read(&bytes, step).unwrap(), expected, "{messages:x?}");
            }
        }
    }

    #[test]
    fn fragments_are_joined_and_other_frames_pass() {
        let ping = frame(LAST | 0x9, b"now");
        let plain = frame(LAST | TEXT, b"plain");
        let bytes = [
            accepted(),
            vec![0x41, 0x03, 0xf2, 0x48, 0xcd],
            ping.clone(),
            vec![0x00, 0x00],
            vec![0x80, 0x04, 0xc9, 0xc9, 0x07, 0x00],
            plain.clone(),
            frame(LAST | COMPRESSED | TEXT, &[0x00]),
            frame(LAST | 0x2, b""),
        ]
        .concat();
        let expected = [
            accepted(),
            ping,
            frame(LAST | TEXT, b"Hello"),
            plain,
            frame(LAST | TEXT, b""),
            frame(LAST | 0x2, b""),
        ]
        .concat();
        for step in [1, 2, bytes.len()] {
            assert_eq!(read(&bytes, step).unwrap(), expected);
        }
    }

    #[test]
    fn long_messages_unpack_with_one_window_and_with_a_new_one_each() {
        let text: Vec<u8> = (0..20_000u32)
            .flat_map(|n| n.wrapping_mul(2_654_435_761).to_string().into_bytes())
            .collect();
        let sizes = [200, 60_000, text.len()];
        let expected = sizes.map(|size| frame(LAST | TEXT, &text[..size])).concat();

        let mut one = compress();
        let mut bytes = accepted();
        for size in sizes {
            bytes.extend(frame(0xc1, &pack(&mut one, &text[..size])));
        }
        let expected_one = [accepted(), expected.clone()].concat();
        assert!(read(&bytes, 1000).unwrap() == expected_one);

        let head = answer(
            "sec-websocket-extensions: x-other, Permessage-Deflate; server_no_context_takeover\r\n",
        );
        let mut bytes = head.clone();
        for size in sizes {
            bytes.extend(frame(0xc1, &pack(&mut compress(), &text[..size])));
        }
        assert!(read(&bytes, 1000).unwrap() == [head, expected].concat());
    }

    #[test]
    fn without_the_extension_everything_passes() {
        let refused = b"HTTP/1.1 426 Upgrade Required\r\n\
            Sec-WebSocket-Extensions: permessage-deflate\r\n\r\n";
        for head in [
            answer(""),
            answer("Sec-WebSocket-Extensions: x-other\r\n"),
            refused.to_vec(),
        ] {
            let bytes = [head, frame(0xc1, &[1, 2, 3])].concat();
            for step in [1, bytes.len()] {
                assert_eq!(read(&bytes, step).unwrap(), bytes);
            }
        }
        let endless = vec![b'a'; MAX_HEAD * 2];
        assert!(read(&endless, 1000).unwrap() == endless);
    }

    #[test]
    fn a_message_that_unpacks_to_too_much_is_refused() {
        let zeros = vec![b'0'; MAX_UNPACKED as usize + 1];
        let fits = frame(0xc1, &pack(&mut compress(), &zeros[1..]));
        assert!(read(&[accepted(), fits].concat(), 8 << 10).is_ok());
        let more = frame(0xc1, &pack(&mut compress(), &zeros));
        assert!(read(&[accepted(), more].concat(), 8 << 10).is_err());
        // The header alone is enough to refuse.
        let announced = [&[0xc1, 127][..], &(MAX_UNPACKED + 1).to_be_bytes()].concat();
        assert!(read(&[accepted(), announced].concat(), 1).is_err());
    }

    #[test]
    fn broken_messages_are_errors() {
        for (what, frames) in [
            ("not deflate", frame(0xc1, &[0xff, 0xff, 0xff])),
            ("masked", vec![0xc1, 0x81, 0, 0, 0, 0, 0]),
            (
                "a message in a message",
                [frame(0x41, &[0xf2]), frame(0x81, b"a")].concat(),
            ),
            (
                "a marked fragment",
                [frame(0x41, &[0xf2]), frame(0xc0, &[0x48])].concat(),
            ),
            (
                "more after the end",
                frame(
                    0xc1,
                    &[0xf3, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00, 1, 2, 3, 4],
                ),
            ),
        ] {
            assert!(read(&[accepted(), frames].concat(), 2).is_err(), "{what}");
        }
    }
}
