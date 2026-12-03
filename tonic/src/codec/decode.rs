/*
 *
 * Copyright 2025 gRPC authors.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to
 * deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 *
 */

use super::compression::{CompressionEncoding, CompressionSettings, decompress};
use super::storage::{Buffer, append};
use super::{BufferSettings, DEFAULT_MAX_RECV_MESSAGE_SIZE, DecodeBuf, Decoder, HEADER_SIZE};
use crate::{Code, Status, body::Body, metadata::MetadataMap};
use bytes::Buf;
use http::{HeaderMap, StatusCode};
use http_body::Body as HttpBody;
use http_body_util::BodyExt;
use std::{
    fmt, future,
    pin::Pin,
    sync::Arc,
    task::ready,
    task::{Context, Poll},
};
use sync_wrapper::SyncWrapper;
use tokio_stream::Stream;
use tracing::{debug, trace};

/// A failure established by the native message decoder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecodeFailure {
    /// The transport ended a message before its prefix or payload completed.
    Truncated,
    /// The message prefix announced a coded length above the configured cap.
    CodedSize {
        /// The configured byte cap.
        maximum: usize,
        /// The byte length in the message prefix.
        observed: usize,
    },
    /// At least one byte beyond the configured cap was produced during inflate.
    InflatedSize {
        /// The configured byte cap.
        maximum: usize,
    },
}

impl fmt::Display for DecodeFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated => formatter.write_str("truncated gRPC message"),
            Self::CodedSize { maximum, observed } => {
                write!(
                    formatter,
                    "gRPC coded message size {observed} exceeds {maximum}"
                )
            }
            Self::InflatedSize { maximum } => {
                write!(formatter, "gRPC inflated message exceeds {maximum} bytes")
            }
        }
    }
}

impl std::error::Error for DecodeFailure {}

fn decoder_failure(mut status: Status, cause: DecodeFailure) -> Status {
    status.set_source(Arc::new(cause));
    status
}

/// Streaming requests and responses.
///
/// This will wrap some inner [`Body`] and [`Decoder`] and provide an interface
/// to fetch the message stream and trailing metadata
pub struct Streaming<T> {
    decoder: SyncWrapper<Box<dyn Decoder<Item = T, Error = Status> + Send + 'static>>,
    inner: StreamingInner,
}

struct StreamingInner {
    body: SyncWrapper<Body>,
    state: State,
    direction: Direction,
    buf: Buffer,
    trailers: Option<HeaderMap>,
    decompress_buf: Buffer,
    receive_high: (usize, usize),
    encoding: Option<CompressionEncoding>,
    max_message_size: Option<usize>,
    terminal_server_status: bool,
}

impl<T> Unpin for Streaming<T> {}

#[derive(Debug, Clone)]
enum State {
    ReadHeader,
    ReadBody {
        compression: Option<CompressionEncoding>,
        len: usize,
    },
    Error(Option<Status>),
}

#[derive(Debug, PartialEq, Eq)]
enum Direction {
    Request,
    Response(StatusCode),
    EmptyResponse,
}

impl<T> Streaming<T> {
    /// Create a new streaming response in the grpc response format for decoding a response [Body]
    /// into message of type T
    pub fn new_response<B, D>(
        decoder: D,
        body: B,
        status_code: StatusCode,
        encoding: Option<CompressionEncoding>,
        max_message_size: Option<usize>,
    ) -> Self
    where
        B: HttpBody + Send + 'static,
        B::Error: Into<crate::BoxError>,
        D: Decoder<Item = T, Error = Status> + Send + 'static,
    {
        Self::new(
            decoder,
            body,
            Direction::Response(status_code),
            encoding,
            max_message_size,
        )
    }

    /// Create empty response. For creating responses that have no content (headers + trailers only)
    pub fn new_empty<B, D>(decoder: D, body: B) -> Self
    where
        B: HttpBody + Send + 'static,
        B::Error: Into<crate::BoxError>,
        D: Decoder<Item = T, Error = Status> + Send + 'static,
    {
        Self::new(decoder, body, Direction::EmptyResponse, None, None)
    }

    /// Create a new streaming request in the grpc response format for decoding a request [Body]
    /// into message of type T
    pub fn new_request<B, D>(
        decoder: D,
        body: B,
        encoding: Option<CompressionEncoding>,
        max_message_size: Option<usize>,
    ) -> Self
    where
        B: HttpBody + Send + 'static,
        B::Error: Into<crate::BoxError>,
        D: Decoder<Item = T, Error = Status> + Send + 'static,
    {
        Self::new(
            decoder,
            body,
            Direction::Request,
            encoding,
            max_message_size,
        )
    }

    fn new<B, D>(
        decoder: D,
        body: B,
        direction: Direction,
        encoding: Option<CompressionEncoding>,
        max_message_size: Option<usize>,
    ) -> Self
    where
        B: HttpBody + Send + 'static,
        B::Error: Into<crate::BoxError>,
        D: Decoder<Item = T, Error = Status> + Send + 'static,
    {
        let settings = decoder.buffer_settings();
        let buffer_size = settings.buffer_size;
        Self {
            decoder: SyncWrapper::new(Box::new(decoder)),
            inner: StreamingInner {
                body: SyncWrapper::new(Body::new(
                    body.map_frame(|frame| {
                        frame.map_data(|mut buf| buf.copy_to_bytes(buf.remaining()))
                    })
                    .map_err(|err| Status::map_error(err.into())),
                )),
                state: State::ReadHeader,
                direction,
                buf: Buffer::new(buffer_size, buffer_size, settings.bounded),
                trailers: None,
                decompress_buf: Buffer::new(0, buffer_size, settings.bounded),
                receive_high: (0, 0),
                encoding,
                max_message_size,
                terminal_server_status: false,
            },
        }
    }
}

impl StreamingInner {
    fn receive_limit(&mut self) -> Result<(), Status> {
        if self.buf.bounded() {
            let limit = self
                .receive_high
                .0
                .checked_add(self.receive_high.1)
                .and_then(|n| n.checked_add(HEADER_SIZE))
                .ok_or_else(|| Status::resource_exhausted("receive capacity overflow"))?;
            self.buf.set_limit(limit);
        }
        Ok(())
    }

    fn decode_chunk(
        &mut self,
        buffer_settings: BufferSettings,
    ) -> Result<Option<DecodeBuf<'_>>, Status> {
        if let State::ReadHeader = self.state {
            if self.buf.remaining() < HEADER_SIZE {
                return Ok(None);
            }

            let compression_encoding = match self.buf.bytes.get_u8() {
                0 => None,
                1 => {
                    {
                        if self.encoding.is_some() {
                            self.encoding
                        } else {
                            // https://grpc.github.io/grpc/core/md_doc_compression.html
                            // An ill-constructed message with its Compressed-Flag bit set but lacking a grpc-encoding
                            // entry different from identity in its metadata MUST fail with INTERNAL status,
                            // its associated description indicating the invalid Compressed-Flag condition.
                            return Err(Status::internal(
                                "protocol error: received message with compressed-flag but no grpc-encoding was specified",
                            ));
                        }
                    }
                }
                f => {
                    trace!("unexpected compression flag");
                    let message = if let Direction::Response(status) = self.direction {
                        format!(
                            "protocol error: received message with invalid compression flag: {f} (valid flags are 0 and 1) while receiving response with status: {status}"
                        )
                    } else {
                        format!(
                            "protocol error: received message with invalid compression flag: {f} (valid flags are 0 and 1), while sending request"
                        )
                    };
                    return Err(Status::internal(message));
                }
            };

            let len = self.buf.bytes.get_u32() as usize;
            let limit = self
                .max_message_size
                .unwrap_or(DEFAULT_MAX_RECV_MESSAGE_SIZE);
            if len > limit {
                return Err(decoder_failure(
                    Status::out_of_range(format!(
                        "Error, decoded message length too large: found {len} bytes, the limit is: {limit} bytes"
                    )),
                    DecodeFailure::CodedSize {
                        maximum: limit,
                        observed: len,
                    },
                ));
            }

            self.receive_high.0 = self.receive_high.0.max(len);
            self.receive_limit()?;
            if !self.buf.bounded() {
                self.buf.prepare(len)?;
            }

            self.state = State::ReadBody {
                compression: compression_encoding,
                len,
            }
        }

        if let State::ReadBody { len, compression } = self.state {
            // if we haven't read enough of the message then return and keep
            // reading
            if self.buf.remaining() < len || self.buf.len() < len {
                return Ok(None);
            }

            let decode_buf = if let Some(encoding) = compression {
                self.decompress_buf.bytes.clear();
                let limit = self
                    .max_message_size
                    .unwrap_or(DEFAULT_MAX_RECV_MESSAGE_SIZE);
                self.decompress_buf.set_limit(limit);

                if let Err(err) = decompress(
                    CompressionSettings {
                        encoding,
                        buffer_growth_interval: buffer_settings.buffer_size,
                    },
                    &mut self.buf,
                    &mut self.decompress_buf,
                    limit,
                    len,
                ) {
                    if matches!(err.kind(), std::io::ErrorKind::WriteZero) {
                        return Err(decoder_failure(
                            Status::resource_exhausted(format!(
                                "Error decompressing: size limit, of {limit} bytes, exceeded while decompressing message"
                            )),
                            DecodeFailure::InflatedSize { maximum: limit },
                        ));
                    }
                    let message = if let Direction::Response(status) = self.direction {
                        format!(
                            "Error decompressing: {err}, while receiving response with status: {status}"
                        )
                    } else {
                        format!("Error decompressing: {err}, while sending request")
                    };
                    return Err(Status::internal(message));
                }
                let decompressed_len = self.decompress_buf.len();
                DecodeBuf::new(&mut self.decompress_buf, decompressed_len)
            } else {
                DecodeBuf::new(&mut self.buf, len)
            };

            return Ok(Some(decode_buf));
        }

        Ok(None)
    }

    // Returns Some(()) if data was found or None if the loop in `poll_next` should break
    fn poll_frame(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<()>, Status>> {
        let frame = match ready!(Pin::new(self.body.get_mut()).poll_frame(cx)) {
            Some(Ok(frame)) => frame,
            Some(Err(status)) => {
                if self.direction == Direction::Request && status.code() == Code::Cancelled {
                    return Poll::Ready(Ok(None));
                }

                let _ = std::mem::replace(&mut self.state, State::Error(Some(status.clone())));
                debug!("decoder inner stream error: {:?}", status);
                return Poll::Ready(Err(status));
            }
            None => {
                // FIXME: improve buf usage.
                return Poll::Ready(self.end_of_stream().map(|()| None));
            }
        };

        Poll::Ready(if frame.is_data() {
            let bytes = frame.into_data().unwrap();
            self.receive_high.1 = self.receive_high.1.max(bytes.len());
            self.receive_limit()?;
            append(&mut self.buf, bytes)?;
            Ok(Some(()))
        } else if frame.is_trailers() {
            // A body that stops partway keeps its trailers from becoming the
            // stream's received status.
            self.end_of_stream()?;
            if let Some(trailers) = &mut self.trailers {
                trailers.extend(frame.into_trailers().unwrap());
            } else {
                self.trailers = Some(frame.into_trailers().unwrap());
            }

            self.end_of_stream().map(|()| None)
        } else {
            panic!("unexpected frame: {frame:?}");
        })
    }

    /// Ends the message stream. A body that stops partway through a message
    /// fails with `INTERNAL`, whatever status the trailers carry, as required
    /// by "End of stream" in the gRPC over HTTP/2 spec. The error is yielded
    /// once.
    fn end_of_stream(&mut self) -> Result<(), Status> {
        if matches!(self.state, State::ReadHeader) && !self.buf.has_remaining() {
            return Ok(());
        }
        trace!("unexpected EOF decoding stream, state: {:?}", self.state);
        self.state = State::Error(None);
        Err(decoder_failure(
            Status::internal("Unexpected EOF decoding stream."),
            DecodeFailure::Truncated,
        ))
    }

    fn response(&mut self) -> Result<(), Status> {
        if let Direction::Response(status) = self.direction {
            self.terminal_server_status = self
                .trailers
                .as_ref()
                .is_some_and(|fields| fields.contains_key(Status::GRPC_STATUS));
            if let Err(Some(e)) = crate::status::infer_grpc_status(self.trailers.as_ref(), status) {
                // If the trailers contain a grpc-status, then we should return that as the error
                // and otherwise stop the stream (by taking the error state)
                self.trailers.take();
                return Err(e);
            }
        }
        Ok(())
    }
}

impl<T> Streaming<T> {
    pub(crate) fn with_terminal_server_status(mut self) -> Self {
        self.inner.terminal_server_status = true;
        self
    }

    /// Whether the stream reached the received server status after completing
    /// message framing. This includes an OK trailers-only response.
    pub fn terminal_server_status_received(&self) -> bool {
        self.inner.terminal_server_status
    }

    /// Fetch the next message from this stream.
    ///
    /// # Return value
    ///
    /// - `Result::Err(val)` means a gRPC error was sent by the sender instead
    ///   of a valid response message. Refer to [`Status::code`] and
    ///   [`Status::message`] to examine possible error causes.
    ///
    /// - `Result::Ok(None)` means the stream was closed by the sender and no
    ///   more messages will be delivered. Further attempts to call
    ///   [`Streaming::message`] will result in the same return value.
    ///
    /// - `Result::Ok(Some(val))` means the sender streamed a valid response
    ///   message `val`.
    ///
    /// ```rust
    /// # use tonic::{Streaming, Status, codec::Decoder};
    /// # use std::fmt::Debug;
    /// # async fn next_message_ex<T, D>(mut request: Streaming<T>) -> Result<(), Status>
    /// # where T: Debug,
    /// # D: Decoder<Item = T, Error = Status> + Send  + 'static,
    /// # {
    /// if let Some(next_message) = request.message().await? {
    ///     println!("{:?}", next_message);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn message(&mut self) -> Result<Option<T>, Status> {
        match future::poll_fn(|cx| Pin::new(&mut *self).poll_next(cx)).await {
            Some(Ok(m)) => Ok(Some(m)),
            Some(Err(e)) => Err(e),
            None => Ok(None),
        }
    }

    /// Fetch the trailing metadata.
    ///
    /// This will drain the stream of all its messages to receive the trailing
    /// metadata. If [`Streaming::message`] returns `None` then this function
    /// will not need to poll for trailers since the body was totally consumed.
    ///
    /// ```rust
    /// # use tonic::{Streaming, Status};
    /// # async fn trailers_ex<T>(mut request: Streaming<T>) -> Result<(), Status> {
    /// if let Some(metadata) = request.trailers().await? {
    ///     println!("{:?}", metadata);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn trailers(&mut self) -> Result<Option<MetadataMap>, Status> {
        // Shortcut to see if we already pulled the trailers in the stream step
        // we need to do that so that the stream can error on trailing grpc-status
        if let Some(trailers) = self.inner.trailers.take() {
            return Ok(Some(MetadataMap::from_headers(trailers)));
        }

        // To fetch the trailers we must clear the body and drop it.
        while self.message().await?.is_some() {}

        // Since we call poll_trailers internally on poll_next we need to
        // check if it got cached again.
        if let Some(trailers) = self.inner.trailers.take() {
            return Ok(Some(MetadataMap::from_headers(trailers)));
        }

        // We've polled through all the frames, and still no trailers, return None
        Ok(None)
    }

    fn decode_chunk(&mut self) -> Result<Option<T>, Status> {
        match self
            .inner
            .decode_chunk(self.decoder.get_mut().buffer_settings())?
        {
            Some(mut decode_buf) => match self.decoder.get_mut().decode(&mut decode_buf)? {
                Some(msg) => {
                    self.inner.state = State::ReadHeader;
                    Ok(Some(msg))
                }
                None => Ok(None),
            },
            None => Ok(None),
        }
    }
}

impl<T> Stream for Streaming<T> {
    type Item = Result<T, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            // When the stream encounters an error yield that error once and then on subsequent
            // calls to poll_next return Poll::Ready(None) indicating that the stream has been
            // fully exhausted.
            if let State::Error(status) = &mut self.inner.state {
                return Poll::Ready(status.take().map(Err));
            }

            if let Some(item) = self.decode_chunk()? {
                return Poll::Ready(Some(Ok(item)));
            }

            if ready!(self.inner.poll_frame(cx))?.is_none() {
                match self.inner.response() {
                    Ok(()) => return Poll::Ready(None),
                    Err(err) => self.inner.state = State::Error(Some(err)),
                }
            }
        }
    }
}

impl<T> fmt::Debug for Streaming<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Streaming").finish()
    }
}

#[cfg(test)]
static_assertions::assert_impl_all!(Streaming<()>: Send, Sync);

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use http_body::Frame;
    use http_body_util::StreamBody;
    use std::error::Error as _;

    struct BytesDecoder;
    impl Decoder for BytesDecoder {
        type Item = Bytes;
        type Error = Status;

        fn decode(&mut self, data: &mut DecodeBuf<'_>) -> Result<Option<Bytes>, Status> {
            Ok(Some(data.copy_to_bytes(data.remaining())))
        }
    }

    fn response(
        frames: Vec<Frame<Bytes>>,
        encoding: Option<CompressionEncoding>,
        maximum: usize,
    ) -> Streaming<Bytes> {
        let body = StreamBody::new(tokio_stream::iter(
            frames.into_iter().map(Ok::<Frame<Bytes>, std::io::Error>),
        ));
        Streaming::new_response(BytesDecoder, body, StatusCode::OK, encoding, Some(maximum))
    }

    fn trailers(code: &'static str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(Status::GRPC_STATUS, http::HeaderValue::from_static(code));
        headers
    }

    fn expect_decode_failure(error: Status, expected: DecodeFailure) {
        assert_eq!(
            error.source().and_then(|source| source.downcast_ref()),
            Some(&expected),
        );
        assert!(!error.is_terminal_server_status());
    }

    #[tokio::test]
    async fn eof_and_trailers_require_a_complete_prefix_and_payload() {
        for partial in [&[0, 0][..], &[0, 0, 0, 0, 1][..]] {
            for with_trailers in [false, true] {
                let mut frames = vec![Frame::data(Bytes::copy_from_slice(partial))];
                if with_trailers {
                    frames.push(Frame::trailers(trailers("0")));
                }
                let mut stream = response(frames, None, 256);
                expect_decode_failure(
                    stream.message().await.unwrap_err(),
                    DecodeFailure::Truncated,
                );
                assert!(!stream.terminal_server_status_received());
            }
        }
    }

    #[tokio::test]
    async fn checked_message_boundary_keeps_the_terminal_status_provenance() {
        let data = Frame::data(Bytes::from_static(&[0, 0, 0, 0, 1, b'x']));
        let mut stream = response(vec![data, Frame::trailers(trailers("0"))], None, 256);
        assert_eq!(stream.message().await.unwrap().unwrap(), b"x"[..]);
        assert!(!stream.terminal_server_status_received());
        assert!(stream.message().await.unwrap().is_none());
        assert!(stream.terminal_server_status_received());

        let mut malformed_message = trailers("2");
        malformed_message.insert(Status::GRPC_MESSAGE, http::HeaderValue::from_static("%FF"));
        let mut stream = response(vec![Frame::trailers(malformed_message)], None, 256);
        assert!(
            stream
                .message()
                .await
                .unwrap_err()
                .is_terminal_server_status()
        );

        let mut stream = response(Vec::new(), None, 256);
        assert!(
            !stream
                .message()
                .await
                .unwrap_err()
                .is_terminal_server_status()
        );
    }

    #[tokio::test]
    async fn coded_size_failure_has_the_announced_bytes() {
        let data = Frame::data(Bytes::from_static(&[0, 0, 0, 0, 5]));
        let mut stream = response(vec![data], None, 4);
        expect_decode_failure(
            stream.message().await.unwrap_err(),
            DecodeFailure::CodedSize {
                maximum: 4,
                observed: 5,
            },
        );
    }

    #[cfg(feature = "gzip")]
    #[tokio::test]
    async fn inflate_size_failure_has_the_configured_cap() {
        use std::io::Write as _;
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gzip.write_all(&[0; 512]).unwrap();
        let coded = gzip.finish().unwrap();
        assert!(coded.len() < 256);
        let mut data = vec![1];
        data.extend_from_slice(&(coded.len() as u32).to_be_bytes());
        data.extend(coded);
        let mut stream = response(
            vec![Frame::data(Bytes::from(data))],
            Some(CompressionEncoding::Gzip),
            256,
        );
        expect_decode_failure(
            stream.message().await.unwrap_err(),
            DecodeFailure::InflatedSize { maximum: 256 },
        );
    }
}

#[cfg(test)]
mod end_of_stream_tests {
    use super::*;
    use bytes::{BufMut, Bytes, BytesMut};
    use http::HeaderValue;
    use http_body::Frame;
    use http_body_util::StreamBody;

    const MESSAGE: &[u8] = b"message";

    // Bytes that stop partway through the message after `MESSAGE`.
    const TRUNCATED_TAILS: [&[u8]; 3] = [
        // Part of a message header.
        &[0, 0, 0],
        // A header announcing 5 bytes, with none of them.
        &[0, 0, 0, 0, 5],
        // A header announcing 5 bytes, with 2 of them.
        &[0, 0, 0, 0, 5, 1, 2],
    ];

    #[tokio::test]
    async fn request_ending_partway_through_message_is_internal() {
        for tail in TRUNCATED_TAILS {
            for trailers in [None, Some(HeaderMap::new())] {
                let case = format!("tail {tail:?}, trailers {trailers:?}");
                let stream = Streaming::new_request(BytesDecoder, body(tail, trailers), None, None);
                assert_truncated(stream, &case).await;
            }
        }
    }

    #[tokio::test]
    async fn response_ending_partway_through_message_is_internal() {
        for tail in TRUNCATED_TAILS {
            // The truncation is reported whether the trailers are missing or
            // carry an OK or non-OK status.
            for grpc_status in [None, Some("0"), Some("14")] {
                let case = format!("tail {tail:?}, grpc-status {grpc_status:?}");
                let stream = Streaming::new_response(
                    BytesDecoder,
                    body(tail, grpc_status.map(status_trailers)),
                    StatusCode::OK,
                    None,
                    None,
                );
                assert_truncated(stream, &case).await;
            }
        }
    }

    #[tokio::test]
    async fn stream_ending_on_message_boundary_is_not_truncated() {
        // A request body that ends after a complete message ends the stream.
        let mut request = Streaming::new_request(BytesDecoder, body(&[], None), None, None);
        assert_message(&mut request).await;
        assert!(request.message().await.unwrap().is_none());

        // A zero-length message at the end is complete, not truncated.
        let mut empty_last =
            Streaming::new_request(BytesDecoder, body(&[0, 0, 0, 0, 0], None), None, None);
        assert_message(&mut empty_last).await;
        let message = empty_last.message().await.unwrap();
        assert_eq!(message.as_deref(), Some(&b""[..]));
        assert!(empty_last.message().await.unwrap().is_none());

        // OK trailers after a complete message end the stream.
        let mut ok = Streaming::new_response(
            BytesDecoder,
            body(&[], Some(status_trailers("0"))),
            StatusCode::OK,
            None,
            None,
        );
        assert_message(&mut ok).await;
        assert!(ok.message().await.unwrap().is_none());

        // A non-OK status in the trailers is reported as sent.
        let mut unavailable = Streaming::new_response(
            BytesDecoder,
            body(&[], Some(status_trailers("14"))),
            StatusCode::OK,
            None,
            None,
        );
        assert_message(&mut unavailable).await;
        let err = unavailable.message().await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
    }

    struct BytesDecoder;

    impl Decoder for BytesDecoder {
        type Item = Bytes;
        type Error = Status;

        fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<Bytes>, Status> {
            Ok(Some(buf.copy_to_bytes(buf.remaining())))
        }
    }

    // A body holding `MESSAGE`, then `tail`, then `trailers` if present.
    fn body(
        tail: &[u8],
        trailers: Option<HeaderMap>,
    ) -> StreamBody<impl Stream<Item = Result<Frame<Bytes>, Status>>> {
        let mut data = BytesMut::new();
        data.put_u8(0);
        data.put_u32(MESSAGE.len() as u32);
        data.put_slice(MESSAGE);
        data.put_slice(tail);
        let frames =
            std::iter::once(Frame::data(data.freeze())).chain(trailers.map(Frame::trailers));
        StreamBody::new(tokio_stream::iter(frames.map(Ok)))
    }

    fn status_trailers(grpc_status: &'static str) -> HeaderMap {
        let mut trailers = HeaderMap::new();
        trailers.insert(Status::GRPC_STATUS, HeaderValue::from_static(grpc_status));
        trailers
    }

    async fn assert_message(stream: &mut Streaming<Bytes>) {
        let message = stream.message().await.unwrap();
        assert_eq!(message.as_deref(), Some(MESSAGE));
    }

    async fn assert_truncated(mut stream: Streaming<Bytes>, case: &str) {
        // The complete message before the truncation is still delivered.
        let message = stream.message().await.unwrap();
        assert_eq!(message.as_deref(), Some(MESSAGE), "{case}");

        // The truncation fails the stream with INTERNAL.
        let err = stream.message().await.unwrap_err();
        assert_eq!(err.code(), Code::Internal, "{case}: {err:?}");

        // The error is yielded once, then the stream ends.
        let after = stream.message().await;
        assert!(matches!(after, Ok(None)), "{case}: {after:?}");
    }
}
