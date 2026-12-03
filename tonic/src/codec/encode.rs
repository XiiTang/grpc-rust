use super::compression::{
    CompressionEncoding, CompressionSettings, SingleMessageCompressionOverride, compress,
};
use super::storage::Buffer;
use super::{BufferSettings, DEFAULT_MAX_SEND_MESSAGE_SIZE, EncodeBuf, Encoder, HEADER_SIZE};
use crate::Status;
use bytes::{BufMut, Bytes};
use http::HeaderMap;
use http_body::{Body, Frame};
use pin_project::pin_project;
use std::{
    pin::Pin,
    task::{Context, Poll, ready},
};
use tokio_stream::{Stream, StreamExt, adapters::Fuse};

/// An encoded message exceeded the configured outgoing payload limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EncodedSizeExceeded {
    /// The configured byte limit.
    pub maximum: usize,
    /// The encoded payload length, excluding the gRPC prefix.
    pub observed: usize,
}

impl std::fmt::Display for EncodedSizeExceeded {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "encoded message size {} exceeds {}",
            self.observed, self.maximum
        )
    }
}

impl std::error::Error for EncodedSizeExceeded {}

/// Combinator for efficient encoding of messages into reasonably sized buffers.
/// EncodedBytes encodes ready messages from its delegate stream into a BytesMut,
/// splitting off and yielding a buffer when either:
///  * The delegate stream polls as not ready, or
///  * The encoded buffer surpasses YIELD_THRESHOLD.
#[pin_project(project = EncodedBytesProj)]
#[derive(Debug)]
struct EncodedBytes<T, U> {
    #[pin]
    source: Fuse<U>,
    encoder: T,
    compression_encoding: Option<CompressionEncoding>,
    max_message_size: Option<usize>,
    buf: Buffer,
    uncompression_buf: Buffer,
    error: Option<Status>,
}

impl<T: Encoder, U: Stream> EncodedBytes<T, U> {
    fn new(
        encoder: T,
        source: U,
        compression_encoding: Option<CompressionEncoding>,
        compression_override: SingleMessageCompressionOverride,
        max_message_size: Option<usize>,
    ) -> Self {
        let buffer_settings = encoder.buffer_settings();
        let floor = buffer_settings.buffer_size;
        let buf = Buffer::new(floor, floor, buffer_settings.bounded);

        let compression_encoding =
            if compression_override == SingleMessageCompressionOverride::Disable {
                None
            } else {
                compression_encoding
            };

        let uncompression_buf = Buffer::new(
            if compression_encoding.is_some() {
                floor
            } else {
                0
            },
            floor,
            buffer_settings.bounded,
        );

        Self {
            source: source.fuse(),
            encoder,
            compression_encoding,
            max_message_size,
            buf,
            uncompression_buf,
            error: None,
        }
    }
}

impl<T, U> Stream for EncodedBytes<T, U>
where
    T: Encoder<Error = Status>,
    U: Stream<Item = Result<T::Item, Status>>,
{
    type Item = Result<Bytes, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let EncodedBytesProj {
            mut source,
            encoder,
            compression_encoding,
            max_message_size,
            buf,
            uncompression_buf,
            error,
        } = self.project();
        let buffer_settings = encoder.buffer_settings();

        if let Some(status) = error.take() {
            return Poll::Ready(Some(Err(status)));
        }

        loop {
            match source.as_mut().poll_next(cx) {
                Poll::Pending if buf.is_empty() => {
                    return Poll::Pending;
                }
                Poll::Ready(None) if buf.is_empty() => {
                    return Poll::Ready(None);
                }
                Poll::Pending | Poll::Ready(None) => {
                    return Poll::Ready(Some(Ok(buf.take_batch())));
                }
                Poll::Ready(Some(Ok(item))) => {
                    if let Err(status) = encode_item(
                        encoder,
                        buf,
                        uncompression_buf,
                        *compression_encoding,
                        *max_message_size,
                        buffer_settings,
                        item,
                    ) {
                        return Poll::Ready(Some(Err(status)));
                    }

                    if buf.len() >= buffer_settings.yield_threshold {
                        return Poll::Ready(Some(Ok(buf.take_batch())));
                    }
                }
                Poll::Ready(Some(Err(status))) => {
                    if buf.is_empty() {
                        return Poll::Ready(Some(Err(status)));
                    }
                    *error = Some(status);
                    return Poll::Ready(Some(Ok(buf.take_batch())));
                }
            }
        }
    }
}

fn encode_item<T>(
    encoder: &mut T,
    buf: &mut Buffer,
    uncompression_buf: &mut Buffer,
    compression_encoding: Option<CompressionEncoding>,
    max_message_size: Option<usize>,
    buffer_settings: BufferSettings,
    item: T::Item,
) -> Result<(), Status>
where
    T: Encoder<Error = Status>,
{
    let offset = buf.len();

    if buffer_settings.bounded {
        let maximum = max_message_size.unwrap_or(DEFAULT_MAX_SEND_MESSAGE_SIZE);
        let limit = offset
            .checked_add(HEADER_SIZE)
            .and_then(|n| n.checked_add(maximum))
            .ok_or_else(|| Status::resource_exhausted("encode capacity overflow"))?;
        buf.set_limit(limit);
        uncompression_buf.set_limit(maximum);
    }
    buf.prepare(HEADER_SIZE)?;
    unsafe {
        buf.bytes.advance_mut(HEADER_SIZE);
    }

    if let Some(encoding) = compression_encoding {
        uncompression_buf.bytes.clear();

        encoder
            .encode(item, &mut EncodeBuf::new(uncompression_buf))
            .map_err(|err| Status::internal(format!("Error encoding: {err}")))?;

        let uncompressed_len = uncompression_buf.len();
        if buffer_settings.bounded {
            // Allow coded expansion before finish_encoding applies the wire
            // limit. One input byte per coding overhead byte plus 8 KiB
            // covers the gzip/zlib blocks and zstd streaming framing used here.
            let limit = uncompressed_len
                .checked_mul(2)
                .and_then(|n| n.checked_add(buffer_settings.buffer_size.max(8192)))
                .and_then(|n| n.checked_add(buf.len()))
                .ok_or_else(|| Status::resource_exhausted("compression capacity overflow"))?;
            buf.set_limit(limit);
        }

        compress(
            CompressionSettings {
                encoding,
                buffer_growth_interval: buffer_settings.buffer_size,
            },
            uncompression_buf,
            buf,
            uncompressed_len,
        )
        .map_err(|err| Status::internal(format!("Error compressing: {err}")))?;
    } else {
        encoder
            .encode(item, &mut EncodeBuf::new(buf))
            .map_err(|err| Status::internal(format!("Error encoding: {err}")))?;
    }

    // now that we know length, we can write the header
    finish_encoding(
        compression_encoding,
        max_message_size,
        &mut buf.bytes[offset..],
    )
}

fn finish_encoding(
    compression_encoding: Option<CompressionEncoding>,
    max_message_size: Option<usize>,
    buf: &mut [u8],
) -> Result<(), Status> {
    let len = buf.len() - HEADER_SIZE;
    let limit = max_message_size.unwrap_or(DEFAULT_MAX_SEND_MESSAGE_SIZE);
    if len > limit {
        let mut status = Status::out_of_range(format!(
            "Error, encoded message length too large: found {len} bytes, the limit is: {limit} bytes"
        ));
        status.set_source(std::sync::Arc::new(EncodedSizeExceeded {
            maximum: limit,
            observed: len,
        }));
        return Err(status);
    }

    if len > u32::MAX as usize {
        return Err(Status::resource_exhausted(format!(
            "Cannot return body with more than 4GB of data but got {len} bytes"
        )));
    }
    {
        let mut buf = &mut buf[..HEADER_SIZE];
        buf.put_u8(compression_encoding.is_some() as u8);
        buf.put_u32(len as u32);
    }

    Ok(())
}

#[test]
fn an_oversize_coded_payload_keeps_the_measured_lengths() {
    use std::error::Error as _;
    let mut buffer = [0; HEADER_SIZE + 23];
    let status = finish_encoding(None, Some(3), &mut buffer).unwrap_err();
    assert_eq!(status.code(), crate::Code::OutOfRange);
    assert_eq!(
        status.source().and_then(|error| error.downcast_ref()),
        Some(&EncodedSizeExceeded {
            maximum: 3,
            observed: 23,
        }),
    );
    assert_eq!(buffer[..HEADER_SIZE], [0; HEADER_SIZE]);
}

#[derive(Debug)]
enum Role {
    Client,
    Server,
}

/// A specialized implementation of [Body] for encoding [Result<Bytes, Status>].
#[pin_project]
#[derive(Debug)]
pub struct EncodeBody<T, U> {
    #[pin]
    inner: EncodedBytes<T, U>,
    state: EncodeState,
}

#[derive(Debug)]
struct EncodeState {
    error: Option<Status>,
    role: Role,
    is_end_stream: bool,
}

impl<T: Encoder, U: Stream> EncodeBody<T, U> {
    /// Turns a stream of grpc messages into [EncodeBody] which is used by grpc clients for
    /// turning the messages into http frames for sending over the network.
    pub fn new_client(
        encoder: T,
        source: U,
        compression_encoding: Option<CompressionEncoding>,
        max_message_size: Option<usize>,
    ) -> Self {
        Self {
            inner: EncodedBytes::new(
                encoder,
                source,
                compression_encoding,
                SingleMessageCompressionOverride::default(),
                max_message_size,
            ),
            state: EncodeState {
                error: None,
                role: Role::Client,
                is_end_stream: false,
            },
        }
    }

    /// Turns a stream of grpc results (message or error status) into [EncodeBody] which is used by grpc
    /// servers for turning the messages into http frames for sending over the network.
    pub fn new_server(
        encoder: T,
        source: U,
        compression_encoding: Option<CompressionEncoding>,
        compression_override: SingleMessageCompressionOverride,
        max_message_size: Option<usize>,
    ) -> Self {
        Self {
            inner: EncodedBytes::new(
                encoder,
                source,
                compression_encoding,
                compression_override,
                max_message_size,
            ),
            state: EncodeState {
                error: None,
                role: Role::Server,
                is_end_stream: false,
            },
        }
    }
}

impl EncodeState {
    fn trailers(&mut self) -> Option<Result<HeaderMap, Status>> {
        match self.role {
            Role::Client => None,
            Role::Server => {
                if self.is_end_stream {
                    return None;
                }

                self.is_end_stream = true;
                let status = if let Some(status) = self.error.take() {
                    status
                } else {
                    Status::ok("")
                };
                Some(status.to_header_map())
            }
        }
    }
}

impl<T, U> Body for EncodeBody<T, U>
where
    T: Encoder<Error = Status>,
    U: Stream<Item = Result<T::Item, Status>>,
{
    type Data = Bytes;
    type Error = Status;

    fn is_end_stream(&self) -> bool {
        self.state.is_end_stream
    }

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let self_proj = self.project();
        match ready!(self_proj.inner.poll_next(cx)) {
            Some(Ok(d)) => Some(Ok(Frame::data(d))).into(),
            Some(Err(status)) => match self_proj.state.role {
                Role::Client => Some(Err(status)).into(),
                Role::Server => {
                    self_proj.state.is_end_stream = true;
                    Some(Ok(Frame::trailers(status.to_header_map()?))).into()
                }
            },
            None => self_proj
                .state
                .trailers()
                .map(|t| t.map(Frame::trailers))
                .into(),
        }
    }
}

#[cfg(all(test, feature = "gzip", feature = "deflate", feature = "zstd"))]
mod tests {
    use super::*;
    use bytes::Buf;

    struct Raw;

    impl Encoder for Raw {
        type Item = Bytes;
        type Error = Status;

        fn buffer_settings(&self) -> BufferSettings {
            BufferSettings::default().bounded()
        }

        fn encode(&mut self, item: Bytes, buf: &mut EncodeBuf<'_>) -> Result<(), Status> {
            buf.try_reserve(item.len())?;
            buf.put(item);
            Ok(())
        }
    }

    #[tokio::test]
    async fn bounded_batches_keep_wire_size_validation_and_exact_messages() {
        let payload = Bytes::from(vec![b'x'; 64 * 1024]);
        for encoding in [
            None,
            Some(CompressionEncoding::Gzip),
            Some(CompressionEncoding::Deflate),
            Some(CompressionEncoding::Zstd),
        ] {
            let items = tokio_stream::iter([Ok(Bytes::from_static(b"a")), Ok(payload.clone())]);
            let mut body = std::pin::pin!(EncodeBody::new_client(
                Raw,
                items,
                encoding,
                Some(payload.len())
            ));
            let frame = std::future::poll_fn(|cx| body.as_mut().poll_frame(cx))
                .await
                .unwrap()
                .unwrap();
            let mut bytes = frame.into_data().unwrap();
            for input in [b"a".as_slice(), payload.as_ref()] {
                assert_eq!(bytes.get_u8(), u8::from(encoding.is_some()));
                let len = bytes.get_u32() as usize;
                let coded = bytes.split_to(len);
                if let Some(encoding) = encoding {
                    let mut coded_buffer = Buffer::new(0, 8192, false);
                    coded_buffer.bytes.put(coded);
                    let mut out = Buffer::new(0, 8192, true);
                    out.set_limit(input.len());
                    super::super::compression::decompress(
                        CompressionSettings {
                            encoding,
                            buffer_growth_interval: 8192,
                        },
                        &mut coded_buffer,
                        &mut out,
                        input.len(),
                        len,
                    )
                    .unwrap();
                    assert_eq!(&out[..], input);
                } else {
                    assert_eq!(coded, input);
                }
            }
            assert!(bytes.is_empty());
        }

        let items = tokio_stream::iter([Ok(Bytes::from_static(b"a"))]);
        let mut body = std::pin::pin!(EncodeBody::new_client(
            Raw,
            items,
            Some(CompressionEncoding::Gzip),
            Some(1),
        ));
        let failure = std::future::poll_fn(|cx| body.as_mut().poll_frame(cx))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(failure.code(), crate::Code::OutOfRange);
    }
}
