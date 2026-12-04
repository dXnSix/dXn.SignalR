//! Inbound and outbound hub-message framing: ASCII Record Separator (`0x1E`) for text (JSON)
//! records and little-endian base-128 varint length prefixes for binary (MessagePack) records.

use crate::{
    error::ProtocolError,
    messages::{RECORD_SEPARATOR, RECORD_SEPARATOR_BYTE},
};

/// The longest VarInt length prefix a binary frame needs (up to 2 GiB, 5 bytes).
pub const MAX_VARINT_PREFIX: usize = 5;

fn too_large(limit: usize) -> ProtocolError {
    ProtocolError::protocol(format!(
        "the peer sent a message larger than the {limit}-byte maximum message size"
    ))
}

fn check_limit(limit: Option<usize>, length: usize) -> Result<(), ProtocolError> {
    match limit {
        Some(limit) if length > limit => Err(too_large(limit)),
        _ => Ok(()),
    }
}

/// Appends `payload` followed by the ASCII record separator (`0x1E`) to `out`.
pub fn write_text_message(payload: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(payload);
    out.push(RECORD_SEPARATOR_BYTE);
}

/// Attempts to parse one `0x1E`-delimited text record from `input`, advancing `input` past the
/// record and its separator when complete. Returns `None` without advancing when no separator is
/// present yet.
pub fn try_parse_text_message<'a>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
    let end = input
        .iter()
        .position(|byte| *byte == RECORD_SEPARATOR_BYTE)?;
    let (record, rest) = input.split_at(end);
    *input = rest.get(1..).unwrap_or_default();
    Some(record)
}

/// Frames JSON records across text WebSocket messages.
#[derive(Debug, Default)]
pub struct TextRecords {
    pending: String,
    limit: Option<usize>,
}

impl TextRecords {
    /// Creates a new text record framer with an optional maximum record size in bytes.
    pub fn new(limit: Option<usize>) -> Self {
        Self {
            pending: String::new(),
            limit,
        }
    }

    /// Returns any incomplete trailing bytes buffered from previous feeds.
    pub fn pending(&self) -> &str {
        &self.pending
    }

    /// Clears any buffered trailing text.
    pub fn clear(&mut self) {
        self.pending.clear();
    }

    /// Calls `each` with every complete record of `text`, preceded by what earlier messages left,
    /// in order, until `each` returns `Some` (which stops framing); keeps the incomplete rest.
    /// A record larger than the maximum message size is a protocol violation.
    pub fn feed<R>(
        &mut self,
        text: &str,
        mut each: impl FnMut(&str) -> Option<R>,
    ) -> Result<Option<R>, ProtocolError> {
        if self.pending.is_empty() {
            return self.frame(text, &mut each);
        }
        let mut buffer = std::mem::take(&mut self.pending);
        buffer.push_str(text);
        self.frame(&buffer, &mut each)
    }

    fn frame<R>(
        &mut self,
        text: &str,
        each: &mut impl FnMut(&str) -> Option<R>,
    ) -> Result<Option<R>, ProtocolError> {
        let (complete, rest) = match text.rfind(RECORD_SEPARATOR) {
            Some(end) => text.split_at(end + RECORD_SEPARATOR.len()),
            None => ("", text),
        };
        for record in complete
            .split(RECORD_SEPARATOR)
            .filter(|record| !record.is_empty())
        {
            check_limit(self.limit, record.len())?;
            if let Some(ended) = each(record) {
                return Ok(Some(ended));
            }
        }
        check_limit(self.limit, rest.len())?;
        self.pending = rest.to_string();
        Ok(None)
    }
}

/// Writes `value` as a little-endian base-128 varint into `prefix`; returns how many bytes it took.
pub(crate) fn write_varint_array(mut value: usize, prefix: &mut [u8; MAX_VARINT_PREFIX]) -> usize {
    let mut written = 0;
    for slot in prefix.iter_mut() {
        let mut byte = (value & 0x7F) as u8;
        value >>= 7;
        if value > 0 {
            byte |= 0x80;
        }
        *slot = byte;
        written += 1;
        if value == 0 {
            break;
        }
    }
    written
}

/// Appends the varint length prefix for `length` to `out`.
pub fn write_length_prefix(length: usize, out: &mut Vec<u8>) {
    let mut prefix = [0u8; MAX_VARINT_PREFIX];
    let written = write_varint_array(length, &mut prefix);
    out.extend(prefix.iter().take(written));
}

/// Encodes `value` as a little-endian base-128 varint.
pub fn encode_varint(value: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(MAX_VARINT_PREFIX);
    write_length_prefix(value, &mut out);
    out
}

/// Frames a binary payload with its varint length prefix.
pub fn frame_binary_message(payload: &[u8]) -> Vec<u8> {
    let mut prefix = [0u8; MAX_VARINT_PREFIX];
    let written = write_varint_array(payload.len(), &mut prefix);
    let mut framed = Vec::with_capacity(written + payload.len());
    framed.extend(prefix.iter().take(written));
    framed.extend_from_slice(payload);
    framed
}

/// The parse of a length prefix (a little-endian base-128 varint of at most 5 bytes, below 2 GiB
/// as ASP.NET Core's `BinaryMessageParser` requires).
enum Prefix {
    Complete { length: usize, size: usize },
    Incomplete,
}

fn parse_prefix(bytes: &[u8]) -> Result<Prefix, ProtocolError> {
    let mut length = 0usize;
    for (index, byte) in bytes.iter().take(MAX_VARINT_PREFIX).enumerate() {
        if index == 4 && *byte > 7 {
            return Err(ProtocolError::protocol(
                "Messages over 2GB in size are not supported.",
            ));
        }
        length |= usize::from(byte & 0x7f) << (7 * index);
        if byte & 0x80 == 0 {
            return Ok(Prefix::Complete {
                length,
                size: index + 1,
            });
        }
    }
    if bytes.len() >= MAX_VARINT_PREFIX {
        return Err(ProtocolError::protocol(
            "Messages over 2GB in size are not supported.",
        ));
    }
    Ok(Prefix::Incomplete)
}

/// Decodes a varint length prefix from `data`, returning `(length, bytes_consumed)`.
pub fn decode_varint(data: &[u8]) -> Result<(usize, usize), ProtocolError> {
    match parse_prefix(data)? {
        Prefix::Complete { length, size } => Ok((length, size)),
        Prefix::Incomplete => Err(ProtocolError::protocol(
            "the MessagePack length prefix is truncated",
        )),
    }
}

/// Attempts to parse one varint-length-prefixed binary message from `input`, advancing `input`
/// past the message when complete. Returns `Ok(None)` without advancing on empty or incomplete
/// input, and `Err` when the varint exceeds 2 GiB (5 bytes / `> 0x7FFF_FFFF`).
pub fn try_parse_binary_message<'a>(
    input: &mut &'a [u8],
) -> Result<Option<&'a [u8]>, ProtocolError> {
    if input.is_empty() {
        return Ok(None);
    }
    let Prefix::Complete { length, size } = parse_prefix(input)? else {
        return Ok(None);
    };
    let Some(end) = size.checked_add(length) else {
        return Ok(None);
    };
    let Some(record) = input.get(size..end) else {
        return Ok(None);
    };
    *input = input.get(end..).unwrap_or_default();
    Ok(Some(record))
}

/// Frames length-prefixed MessagePack messages across binary WebSocket messages.
#[derive(Debug, Default)]
pub struct BinaryRecords {
    pending: Vec<u8>,
    limit: Option<usize>,
}

impl BinaryRecords {
    /// Creates a new binary record framer with an optional maximum payload size in bytes.
    pub fn new(limit: Option<usize>) -> Self {
        Self {
            pending: Vec::new(),
            limit,
        }
    }

    /// Returns any incomplete trailing bytes buffered from previous feeds.
    pub fn pending(&self) -> &[u8] {
        &self.pending
    }

    /// Clears any buffered trailing bytes.
    pub fn clear(&mut self) {
        self.pending.clear();
    }

    /// As [`TextRecords::feed`], for length-prefixed binary messages.
    pub fn feed<R>(
        &mut self,
        bytes: &[u8],
        mut each: impl FnMut(&[u8]) -> Option<R>,
    ) -> Result<Option<R>, ProtocolError> {
        if self.pending.is_empty() {
            return self.frame(bytes, &mut each);
        }
        let mut buffer = std::mem::take(&mut self.pending);
        buffer.extend_from_slice(bytes);
        self.frame(&buffer, &mut each)
    }

    fn frame<R>(
        &mut self,
        bytes: &[u8],
        each: &mut impl FnMut(&[u8]) -> Option<R>,
    ) -> Result<Option<R>, ProtocolError> {
        let mut rest = bytes;
        while !rest.is_empty() {
            let Prefix::Complete { length, size } = parse_prefix(rest)? else {
                break;
            };
            check_limit(self.limit, length)?;
            let Some(record) = size.checked_add(length).and_then(|end| rest.get(size..end)) else {
                break;
            };
            rest = rest.get(size + length..).unwrap_or_default();
            if let Some(ended) = each(record) {
                return Ok(Some(ended));
            }
        }
        self.pending = rest.to_vec();
        Ok(None)
    }
}

#[cfg(test)]
mod framing_carryover {
    use super::{BinaryRecords, TextRecords};
    use crate::error::ProtocolError;

    fn collect(records: &mut TextRecords, text: &str) -> Vec<String> {
        let mut seen = Vec::new();
        records
            .feed(text, |record| {
                seen.push(record.to_string());
                None::<()>
            })
            .unwrap();
        seen
    }

    #[test]
    fn framing_carryover_a_json_record_spans_websocket_messages() {
        let mut records = TextRecords::new(None);
        assert_eq!(
            collect(&mut records, "{\"type\":6}\u{1e}{\"type\":1,"),
            ["{\"type\":6}"]
        );
        assert!(collect(&mut records, "\"target\":").is_empty());
        assert_eq!(
            collect(&mut records, "\"x\"}\u{1e}{\"type\":6}\u{1e}"),
            ["{\"type\":1,\"target\":\"x\"}", "{\"type\":6}"]
        );
        assert!(records.pending().is_empty());
    }

    #[test]
    fn framing_carryover_the_maximum_message_size_bounds_records_and_their_rest() {
        let mut records = TextRecords::new(Some(8));
        assert_eq!(collect(&mut records, "{\"a\":1}\u{1e}"), ["{\"a\":1}"]);
        let error = records
            .feed("{\"b\":123456}\u{1e}", |_| None::<()>)
            .unwrap_err();
        assert!(matches!(error, ProtocolError::Protocol(_)));
        let mut partial = TextRecords::new(Some(8));
        assert!(partial.feed("{\"c\":1234567", |_| None::<()>).is_err());
        let mut unbounded = TextRecords::new(None);
        let large = format!("{{\"d\":\"{}\"}}", "x".repeat(1 << 20));
        assert_eq!(collect(&mut unbounded, &format!("{large}\u{1e}")).len(), 1);
    }

    #[test]
    fn framing_carryover_a_messagepack_message_and_its_prefix_span_websocket_messages() {
        let mut records = BinaryRecords::new(None);
        let mut seen: Vec<Vec<u8>> = Vec::new();
        let mut feed = |records: &mut BinaryRecords, bytes: &[u8]| {
            records
                .feed(bytes, |record| {
                    seen.push(record.to_vec());
                    None::<()>
                })
                .unwrap();
        };
        let body = vec![0x07u8; 200];
        let mut message = vec![0xc8, 0x01];
        message.extend_from_slice(&body);
        message.extend_from_slice(&[0x02, 0x91, 0x06]);
        feed(&mut records, &message[..1]);
        feed(&mut records, &message[1..50]);
        feed(&mut records, &message[50..]);
        assert_eq!(seen, [body, vec![0x91, 0x06]]);
        assert!(records.pending().is_empty());
    }

    #[test]
    fn framing_carryover_oversized_prefixes_and_messages_are_protocol_violations() {
        for prefix in [
            &[0x80, 0x80, 0x80, 0x80, 0x80][..],
            &[0xff, 0xff, 0xff, 0xff, 0x08][..],
        ] {
            let error = BinaryRecords::new(None)
                .feed(prefix, |_| None::<()>)
                .unwrap_err();
            assert!(matches!(error, ProtocolError::Protocol(_)), "{prefix:?}");
        }
        assert!(BinaryRecords::new(None)
            .feed(&[0xff, 0xff, 0xff, 0xff, 0x07], |_| None::<()>)
            .is_ok());
        let error = BinaryRecords::new(Some(8))
            .feed(&[0x09, 0x00], |_| None::<()>)
            .unwrap_err();
        assert!(matches!(error, ProtocolError::Protocol(_)));
    }
}

#[cfg(test)]
mod framing_carryover_properties {
    use proptest::prelude::*;

    use super::{frame_binary_message, BinaryRecords, TextRecords};
    use crate::error::ProtocolError;

    fn text_records(limit: Option<usize>, chunks: &[&str]) -> Result<Vec<String>, bool> {
        let mut records = TextRecords::new(limit);
        let mut seen = Vec::new();
        for chunk in chunks {
            records
                .feed(chunk, |record| {
                    seen.push(record.to_string());
                    None::<()>
                })
                .map_err(|error| matches!(error, ProtocolError::Protocol(_)))?;
        }
        Ok(seen)
    }

    fn split_text(text: &str, cuts: &[prop::sample::Index]) -> Vec<String> {
        let boundaries: Vec<usize> = text.char_indices().map(|(index, _)| index).collect();
        let mut positions: Vec<usize> = cuts
            .iter()
            .filter(|_| !boundaries.is_empty())
            .map(|cut| boundaries[cut.index(boundaries.len())])
            .collect();
        positions.sort_unstable();
        positions.dedup();
        let mut chunks = Vec::new();
        let mut start = 0;
        for position in positions {
            chunks.push(text[start..position].to_string());
            start = position;
        }
        chunks.push(text[start..].to_string());
        chunks
    }

    fn binary_records(limit: Option<usize>, chunks: &[&[u8]]) -> Result<Vec<Vec<u8>>, bool> {
        let mut records = BinaryRecords::new(limit);
        let mut seen = Vec::new();
        for chunk in chunks {
            records
                .feed(chunk, |record| {
                    seen.push(record.to_vec());
                    None::<()>
                })
                .map_err(|error| matches!(error, ProtocolError::Protocol(_)))?;
        }
        Ok(seen)
    }

    fn split_bytes<'a>(bytes: &'a [u8], cuts: &[prop::sample::Index]) -> Vec<&'a [u8]> {
        let mut positions: Vec<usize> = cuts.iter().map(|cut| cut.index(bytes.len() + 1)).collect();
        positions.sort_unstable();
        positions.dedup();
        let mut chunks = Vec::new();
        let mut start = 0;
        for position in positions {
            chunks.push(&bytes[start..position]);
            start = position;
        }
        chunks.push(&bytes[start..]);
        chunks
    }

    proptest! {
        #[test]
        fn framing_carryover_json_records_survive_any_split(
            records in prop::collection::vec("[^\u{1e}]{0,24}", 0..8),
            cuts in prop::collection::vec(any::<prop::sample::Index>(), 0..8),
        ) {
            let stream: String = records.iter().map(|record| format!("{record}\u{1e}")).collect();
            let expected: Vec<String> =
                records.into_iter().filter(|record| !record.is_empty()).collect();
            let chunks = split_text(&stream, &cuts);
            let chunks: Vec<&str> = chunks.iter().map(String::as_str).collect();
            prop_assert_eq!(text_records(None, &chunks), Ok(expected));
        }

        #[test]
        fn framing_carryover_arbitrary_text_never_panics(
            chunks in prop::collection::vec(".{0,32}", 0..6),
            limit in prop::option::of(0usize..48),
        ) {
            let chunks: Vec<&str> = chunks.iter().map(String::as_str).collect();
            if let Err(is_proto) = text_records(limit, &chunks) {
                prop_assert!(is_proto);
                prop_assert!(limit.is_some());
            }
        }

        #[test]
        fn framing_carryover_json_records_above_the_maximum_size_fail(
            record in "[^\u{1e}]{9,32}",
        ) {
            let stream = format!("{record}\u{1e}");
            prop_assert_eq!(text_records(Some(8), &[&stream]), Err(true));
        }

        #[test]
        fn framing_carryover_messagepack_messages_survive_any_split(
            payloads in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..300), 0..6),
            cuts in prop::collection::vec(any::<prop::sample::Index>(), 0..8),
        ) {
            let stream: Vec<u8> =
                payloads.iter().flat_map(|payload| frame_binary_message(payload)).collect();
            prop_assert_eq!(binary_records(None, &split_bytes(&stream, &cuts)), Ok(payloads));
        }

        #[test]
        fn framing_carryover_arbitrary_bytes_never_panic(
            bytes in prop::collection::vec(any::<u8>(), 0..256),
            cuts in prop::collection::vec(any::<prop::sample::Index>(), 0..6),
            limit in prop::option::of(0usize..64),
        ) {
            if let Err(is_proto) = binary_records(limit, &split_bytes(&bytes, &cuts)) {
                prop_assert!(is_proto);
            }
        }

        #[test]
        fn framing_carryover_messagepack_messages_within_the_maximum_size_survive_any_split(
            payloads in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..=200), 0..4),
            cuts in prop::collection::vec(any::<prop::sample::Index>(), 0..8),
        ) {
            let stream: Vec<u8> =
                payloads.iter().flat_map(|payload| frame_binary_message(payload)).collect();
            prop_assert_eq!(binary_records(Some(200), &split_bytes(&stream, &cuts)), Ok(payloads));
        }

        #[test]
        fn framing_carryover_messagepack_messages_above_the_maximum_size_fail(
            payload in prop::collection::vec(any::<u8>(), 9..64),
            cuts in prop::collection::vec(any::<prop::sample::Index>(), 0..4),
        ) {
            let stream = frame_binary_message(&payload);
            prop_assert_eq!(
                binary_records(Some(8), &split_bytes(&stream, &cuts)),
                Err(true)
            );
        }
    }
}
