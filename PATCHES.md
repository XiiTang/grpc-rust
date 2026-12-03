# Boundless tonic patches

Based on upstream `tonic-v0.14.6`
(`6cb6056b5a748bc5a29bd48f4602dbc4e552bb7d`). Keep upstream history and licenses.
The default `master` branch mirrors grpc/grpc-rust; Boundless pins patches
from the `boundless` branch after review.

## Preserve the local outgoing coded length

Upstream's `finish_encoding` returns `OutOfRange` with the sizes in the status
text and publishes no oversized frame. The client body passes the status to
the transport, where it can become a stream reset. Keep the status, its text,
both size checks, and the same failed frame boundary. Attach the size fact at
that existing check so Boundless's `grpc::custody::UploadBody` can record it
before the transport consumes the status. The codec test verifies the typed
cause, and Boundless #1558 verifies both the early response path and a producer
blocked on response delivery. Upstream report draft awaits the owner.

## Terminal response provenance, message boundaries and receive limits

Boundless #1198, #1205, #1207, #1357, #1360 and #1430 distinguish a status
received from the server from a codec or transport failure with the same code.
Tonic 0.14.6 also accepts a trailer frame without checking its pending message,
and its native EOF check only checks for buffered bytes. A consumed nonzero
prefix with no payload can therefore leave an empty buffer at an incomplete
boundary. The prefix and inflate limits both returned only a status code and
display text.

`StreamingInner::check_message_boundary` runs at a trailer frame or native
EOF, before choosing the terminal status. It retains request cancellation
handling and the existing limit and compression algorithms. The codec exposes
typed causes for an incomplete frame, an announced coded size beyond its cap,
and output exceeding its inflate cap. The last carries the configured cap
because the decoder has no exact total size. Only the client terminal-head and
trailer inference sites mark an actual server status. Successful inference also
records that fact on the stream so a client can distinguish it from missing
status without interpreting a display string.

The decoder fixtures exercise both partial framing states at both end paths,
terminal status provenance when the message decoder changes its numeric code,
and the actual coded and inflated limit checks. Upstream source for comparison
is `tonic/src/codec/decode.rs`, `tonic/src/status.rs` and
`tonic/src/client/grpc.rs` at `tonic-v0.14.6`.

Tonic v0.14.9 still checks only buffered bytes at native EOF and accepts
trailers before checking the message state. The upstream default branch
has the same decoder at `cb8916a0d0bc8b741a4127872f16b41a92ece8a7`.
[Upstream decoder](https://github.com/grpc/grpc-rust/blob/4c0f455c264fe2ec9f9ab5d0cc7fd2824d5daf70/tonic/src/codec/decode.rs#L280-L329)

The incomplete-message framing fix is tracked upstream and the issue is open.
Retire this part of the patch when a stable Tonic release checks both message
boundaries. [grpc/grpc-rust #3093](https://github.com/grpc/grpc-rust/issues/3093)

The fork requires an empty buffer and
`State::ReadHeader` at both boundaries. An incomplete message returns one
`Internal` error before response status inference. Request-side cancellation
still ends the request stream without a decoding error. Other native body
errors still retain their original status. Complete messages and normal
terminal status inference use the upstream paths. Boundless reads the
structured decoder cause and server status provenance in
`src/protocols/grpc/call.rs` and `src/protocols/grpc/transport.rs`.

Regression evidence on `43bccd4fe2e2e006d695c25e1986ce782f7316aa`:
Windows pool run `rt-07ce4ce3b4524e84bbf68f3065b7b7c3`, nextest
0.9.151, four decoder cases passed with gzip, deflate and zstd enabled.

## Fixed zstd compression dependencies (Boundless #370)

Raise tonic's optional zstd dependency from 0.13 to at least 0.14.3.
RUSTSEC-2026-0391 affects zstd before 0.14.3; the old line also retains
zstd-safe 7.3.0, affected by RUSTSEC-2026-0395 through RUSTSEC-2026-0406.
The fixed line permits zstd-safe 8.2.0 and zstd-sys 2.1.2, which fixes
RUSTSEC-2026-0410. Boundless uses tonic's zstd request and response compression,
so disabling the feature would remove an existing capability.

Upstream `tonic-v0.14.6`, the current fork base, requires zstd 0.13.0.
`tonic-v0.14.9` requires 0.14.3. Drop this patch when updating the fork
to that release or later.

The existing codec remains the single framing/compression checkpoint. Its
private compression functions use zstd's stream Encoder and Decoder; no API
adaptation or alternative compression path is introduced. Cargo's minimum
version requirement applies to every consumer enabling tonic's zstd feature.

Regression evidence: `cargo test -p compression -- zstd` exercises request and
response compression, negotiation, unary and streaming calls with the existing
upstream fixtures: 21 passed on macOS arm64. Boundless's advisory gate checks the resolved dependency
versions, and its independent Python peer exercises zstd on the wire.

## Typed compression-header refusal (Boundless #375)

`CompressionEncoding::from_encoding_header` remains the single acceptance
checkpoint for request and response compression. Its private construction of
`codec::CompressionError` keeps the first received header's bytes and an
`Unsupported` reason in the Status error source. Unknown and disabled encodings
retain Code::Unimplemented and the accepted-encoding response metadata. UTF-8 header values retain upstream's existing refusal message. Only non-UTF-8
values use a fixed safe message; both cases attach the same typed source.

Boundless reads this source instead of repeating Tonic's acceptance rules.
Regression: `codec::compression::tests::refused_encoding_retains_typed_bytes_and_reason`
checks unknown, disabled and non-UTF-8 values, identity and enabled gzip;
`cargo test -p tonic --lib --features gzip,deflate,zstd -- codec::` and
`cargo test -p compression` exercise the existing codec and compression paths
(7 codec and 63 compression tests passed on macOS arm64). The compression
response fixture also reads the public typed source; request and client-stream
fixtures retain upstream's UTF-8 refusal text after its wire round trip.
The checkpoint regression checks both message paths and their typed sources.
Retire when upstream exposes equivalent structured refusal data.

## A compressed message decodes only as complete coded data (Boundless #280)

`codec::compression::decompress`, called only by the decoder's
`decode_chunk`, is the single checkpoint for compressed messages in both
directions. Upstream reads the message's `len` bytes with flate2's
single-stream `GzDecoder` or `ZlibDecoder` through `std::io::copy`, then
advances past all `len` bytes whether the decoder used them or not (upstream
`master` `dccf644d` is unchanged). A gzip message holding a second member or
trailing bytes therefore decodes as its first member only, and a deflate
message decodes as whatever its zlib stream produced before the bytes ended:
trailing bytes are dropped, and a stream cut short, even an empty one, is
read as a complete, shorter message. The call then ends with the peer's
`grpc-status: 0`.

The patch keeps the signature, framing, size-limited writer and status
conversion. gzip reads members in sequence (`MultiGzDecoder`), as RFC 1952
defines a gzip file and grpc-go's multistream `gzip.Reader` reads to EOF;
anything after the last member is an error. deflate inflates one zlib stream
with `flate2::Decompress` and requires its stream end (Adler-32 checked) with
every input byte used, as gRPC core's `ZlibBody` refuses "not all input
consumed" and any end other than `Z_STREAM_END`. zstd is unchanged: its
decoder already reads frames in sequence and refuses trailing or cut data.
The decompressed-size limit still fails with `WriteZero`, which the decoder
maps to `resource_exhausted`; every other failure stays `Status::internal`.

Regression: `codec::compression::tests::a_message_decodes_only_as_complete_coded_data`
decodes, for each encoding, one stream, two streams, trailing garbage,
trailing zeros, a cut checksum, a stream cut in half, an empty message and a
message larger than one inflate chunk, and checks the size limit.
`cargo test -p tonic --lib --features gzip,deflate,zstd -- codec::` (8 passed)
and `cargo test -p compression` (63 passed) pass on macOS arm64. Retire when
upstream checks that decoding used the whole message.

## Bound the zstd receive window

At the existing compressed-message checkpoint, read each frame header and
extent using libzstd, and refuse a declared window greater than 8 MiB. Keep
the streaming decoder's window log at 23 for its native history allocations.
Upstream 0.14.6 uses the decoder's default window policy. In pinned libzstd
1.5.7, the complete-frame shortcut at zstd_decompress.c:2185–2202 runs before
the history-window check at :2231. A complete frame with a known decoded
size can therefore finish within the caller's output space without the
streaming check. The header check applies that same limit to each data frame,
including a late frame in a concatenated message. The scan accepts RFC 8878
Zstandard and skippable frames. Libzstd's streaming decoder can also read
legacy v0.1–v0.7 frames when built with legacy support. Its standard header
reader refuses them at this checkpoint, with the same framing outcome as an
over-window frame. This matches the gRPC peer formats we support, including
klauspost/compress's Go decoder. The policy is local to this checkpoint and
leaves zstd-sys feature selection in place. The existing decompressor still
validates complete data and the decoded-size cap. Refusal uses the same
internal status as other invalid compressed data and Boundless
maps it to its typed message-framing failure.

Regression coverage: the Boundless gRPC receive fixture exercises accepted
8 MiB and refused 16 MiB windows, including a single-pass-eligible frame and
an over-window second frame. It also sends a complete v0.7 raw-block frame.
The Program observes the framing failure without a message or a successful
Status from the refused reply.

## Optional bounded codec staging

Boundless's raw gRPC codec assembles coded messages across many HTTP/2
frames, including replayed responses. Its receive staging keeps the checked
message length and input chunk slack. The independent inflate writer keeps
its decoded-size limit and complete coded-input checks. The encoder stages
one checked uncompressed input and allows compressor expansion before the
existing coded-size check. Batching still yields at the configured threshold
or when the source would wait. Exact batches can leave the encoder without
pinning its larger reusable scratch.

This replaces the Environment callbacks introduced in Boundless #769.
Codecs using the default settings retain upstream's implicit BytesMut growth
and sliced batches. Upstream checks frame lengths before decoding and uses
the same streaming boundaries. The bounded mode supplies no new error,
retry, response ownership or cancellation policy.

The bounded codec tests exercise exact wire sizes, the encoded-size
failure, all three compressors and complete coded input. Pool run
`rt-26747e27b45342f0a628b3009d284dfa` on macOS at `88ef57c` passed 82
Tonic library tests. Strict Clippy had four existing style diagnostics,
also present on the base `fcd2807`, where the removed codec interfaces
additionally had four visibility diagnostics.
