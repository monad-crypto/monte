//! Decode segments straight into typed rows.
//!
//! `apache_avro::Reader` decodes every record into a generic `Value` tree,
//! allocating each field's name afresh per record, and `from_value` then walks
//! that tree a second time. Replay reads millions of records, so this decodes
//! each record's bytes directly through serde, guided by the file's writer
//! schema: a row type names the fields it reads and every other field is
//! skipped in place.
//!
//! Mapping, matching `apache_avro::from_value` so a row type reads the same
//! either way:
//! - a record is a map keyed by field name, so a struct reads by name and a
//!   field the writer left out reads as `None` if it is an `Option`,
//! - an Avro enum is its symbol, so a unit-variant enum reads by name,
//! - a union of `null` and one branch is an `Option`, and any other union read
//!   as a serde enum picks the variant at the union's index,
//! - decimals, bytes and fixed are bytes.
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{
    Codec,
    schema::{Name, Namespace, Schema},
};
use num_bigint::BigInt;
use serde::de::{
    self, DeserializeOwned, DeserializeSeed, Error as _, IntoDeserializer, Visitor,
    value::StrDeserializer,
};
use std::{collections::HashMap, fmt, path::Path, str::FromStr};

const MAGIC: &[u8; 4] = b"Obj\x01";
const SYNC_LEN: usize = 16;

/// Decode every record in `path`, in file order, as a `T` and hand it to
/// `consume`.
///
/// Window membership is the caller's decision, made from each record's own
/// timestamp. Archives are not guaranteed to be sorted -- live recordings
/// interleave streams keyed by exchange event time -- so a reader must never
/// infer a record's window from its position in the file.
pub(crate) fn read_rows<T: DeserializeOwned>(
    path: &Path,
    mut consume: impl FnMut(T) -> Result<()>,
) -> Result<()> {
    read_rows_while(path, |row| consume(row).map(|()| true))
}

/// Like [`read_rows`], but stop at the first row `consume` returns `false`
/// for, leaving the rest of the file unread.
pub(crate) fn read_rows_while<T: DeserializeOwned>(
    path: &Path,
    mut consume: impl FnMut(T) -> Result<bool>,
) -> Result<()> {
    let bytes =
        std::fs::read(path).with_context(|| format!("failed to open {}", path.display()))?;
    let mut input = bytes.as_slice();
    let header =
        Header::read(&mut input).with_context(|| format!("failed to read {}", path.display()))?;
    let mut block = Vec::new();
    while !input.is_empty() {
        let count = header
            .next_block(&mut input, &mut block)
            .with_context(|| format!("failed to decode {}", path.display()))?;
        let mut records = block.as_slice();
        for _ in 0..count {
            let row = T::deserialize(Decoder {
                plan: &header.plan,
                node: header.root,
                input: &mut records,
            })
            .with_context(|| format!("failed to decode {}", path.display()))?;
            if !consume(row)? {
                return Ok(());
            }
        }
        ensure!(
            records.is_empty(),
            "failed to decode {}: block has trailing bytes",
            path.display()
        );
    }
    Ok(())
}

/// Every record in `path` as a `T`.
pub(crate) fn read_all<T: DeserializeOwned>(path: &Path) -> Result<Vec<T>> {
    let mut rows = Vec::new();
    read_rows(path, |row| {
        rows.push(row);
        Ok(())
    })?;
    Ok(rows)
}

struct Header {
    plan: Vec<Node>,
    root: usize,
    codec: Codec,
    sync: [u8; SYNC_LEN],
}

impl Header {
    fn read(input: &mut &[u8]) -> Result<Self> {
        ensure!(
            take(input, MAGIC.len())? == MAGIC,
            "not an Avro object container file"
        );
        let mut schema = None;
        let mut codec = Codec::Null;
        loop {
            let count = block_len(input)?;
            if count == 0 {
                break;
            }
            for _ in 0..count {
                let key = std::str::from_utf8(read_bytes(input)?)?;
                let value = read_bytes(input)?;
                match key {
                    "avro.schema" => schema = Some(Schema::parse_str(std::str::from_utf8(value)?)?),
                    "avro.codec" => {
                        let name = std::str::from_utf8(value)?;
                        codec = Codec::from_str(name)
                            .map_err(|_| anyhow!("unsupported Avro codec {name}"))?;
                    }
                    _ => {}
                }
            }
        }
        let schema = schema.context("Avro header has no schema")?;
        let sync = take(input, SYNC_LEN)?.try_into()?;
        let mut compiler = Compiler::new(&schema)?;
        let root = compiler.compile(&schema, &None)?;
        Ok(Self {
            plan: compiler.plan,
            root,
            codec,
            sync,
        })
    }

    /// Read the next block into `block`, decompressed, and return how many
    /// records it holds.
    fn next_block(&self, input: &mut &[u8], block: &mut Vec<u8>) -> Result<u64> {
        let count = u64::try_from(read_long(input)?).context("negative block count")?;
        let len = usize::try_from(read_long(input)?).context("negative block size")?;
        block.clear();
        block.extend_from_slice(take(input, len)?);
        ensure!(
            take(input, SYNC_LEN)? == self.sync,
            "block sync marker mismatch"
        );
        self.codec.decompress(block)?;
        Ok(count)
    }
}

/// A writer schema compiled to what decoding needs: named references resolved
/// and logical types reduced to the encoding they ride on.
enum Node {
    Null,
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Bytes,
    String,
    Fixed(usize),
    Array(usize),
    Map(usize),
    Union(Vec<usize>),
    Record(Vec<(String, usize)>),
    Enum(Vec<String>),
}

struct Compiler<'s> {
    plan: Vec<Node>,
    named: HashMap<Name, &'s Schema>,
    compiled: HashMap<Name, usize>,
}

impl<'s> Compiler<'s> {
    fn new(schema: &'s Schema) -> Result<Self> {
        let resolved = apache_avro::schema::ResolvedSchema::try_from(schema)?;
        Ok(Self {
            plan: Vec::new(),
            named: resolved.get_names().clone(),
            compiled: HashMap::new(),
        })
    }

    fn push(&mut self, node: Node) -> usize {
        self.plan.push(node);
        self.plan.len() - 1
    }

    fn compile(&mut self, schema: &'s Schema, namespace: &Namespace) -> Result<usize> {
        let node = match schema {
            Schema::Null => Node::Null,
            Schema::Boolean => Node::Boolean,
            Schema::Int | Schema::Date | Schema::TimeMillis => Node::Int,
            Schema::Long
            | Schema::TimeMicros
            | Schema::TimestampMillis
            | Schema::TimestampMicros
            | Schema::TimestampNanos
            | Schema::LocalTimestampMillis
            | Schema::LocalTimestampMicros
            | Schema::LocalTimestampNanos => Node::Long,
            Schema::Float => Node::Float,
            Schema::Double => Node::Double,
            Schema::Bytes | Schema::BigDecimal => Node::Bytes,
            Schema::String | Schema::Uuid => Node::String,
            Schema::Duration => Node::Fixed(12),
            Schema::Decimal(decimal) => return self.compile(&decimal.inner, namespace),
            Schema::Array(array) => Node::Array(self.compile(&array.items, namespace)?),
            Schema::Map(map) => Node::Map(self.compile(&map.types, namespace)?),
            Schema::Union(union) => Node::Union(
                union
                    .variants()
                    .iter()
                    .map(|variant| self.compile(variant, namespace))
                    .collect::<Result<_>>()?,
            ),
            Schema::Fixed(fixed) => Node::Fixed(fixed.size),
            Schema::Enum(schema) => Node::Enum(schema.symbols.clone()),
            Schema::Record(record) => {
                let name = record.name.fully_qualified_name(namespace);
                // Reserve the slot first so a recursive reference finds it.
                let id = self.push(Node::Null);
                self.compiled.insert(name.clone(), id);
                let fields = record
                    .fields
                    .iter()
                    .map(|field| {
                        Ok((
                            field.name.clone(),
                            self.compile(&field.schema, &name.namespace)?,
                        ))
                    })
                    .collect::<Result<_>>()?;
                self.plan[id] = Node::Record(fields);
                return Ok(id);
            }
            Schema::Ref { name } => {
                let name = name.fully_qualified_name(namespace);
                if let Some(&id) = self.compiled.get(&name) {
                    return Ok(id);
                }
                let schema = *self
                    .named
                    .get(&name)
                    .with_context(|| format!("unresolved Avro reference {name}"))?;
                let id = self.compile(schema, &name.namespace)?;
                self.compiled.insert(name, id);
                return Ok(id);
            }
        };
        Ok(self.push(node))
    }
}

#[derive(Debug)]
pub(crate) struct DecodeError(String);

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for DecodeError {}

impl de::Error for DecodeError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self(msg.to_string())
    }
}

impl From<anyhow::Error> for DecodeError {
    fn from(error: anyhow::Error) -> Self {
        Self(format!("{error:#}"))
    }
}

type DecodeResult<T> = std::result::Result<T, DecodeError>;

fn take<'de>(input: &mut &'de [u8], len: usize) -> Result<&'de [u8]> {
    ensure!(input.len() >= len, "unexpected end of Avro data");
    let (head, tail) = input.split_at(len);
    *input = tail;
    Ok(head)
}

fn read_long(input: &mut &[u8]) -> Result<i64> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let byte = *input.first().context("unexpected end of Avro data")?;
        *input = &input[1..];
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok((value >> 1) as i64 ^ -((value & 1) as i64));
        }
    }
    bail!("Avro varint is longer than ten bytes")
}

fn read_len(input: &mut &[u8]) -> Result<usize> {
    usize::try_from(read_long(input)?).context("negative Avro length")
}

fn read_bytes<'de>(input: &mut &'de [u8]) -> Result<&'de [u8]> {
    let len = read_len(input)?;
    take(input, len)
}

/// The item count of the next array or map block; a negative count is
/// followed by the block's byte size, which decoding does not need.
fn block_len(input: &mut &[u8]) -> Result<usize> {
    let count = read_long(input)?;
    if count < 0 {
        read_long(input)?;
    }
    usize::try_from(count.unsigned_abs()).context("Avro block count overflows")
}

fn union_branch(plan: &[Node], node: usize, input: &mut &[u8]) -> Result<usize> {
    let Node::Union(branches) = &plan[node] else {
        return Ok(node);
    };
    let index = read_long(input)?;
    usize::try_from(index)
        .ok()
        .and_then(|index| branches.get(index).copied())
        .with_context(|| format!("Avro union index {index} out of range"))
}

struct Decoder<'a, 'de> {
    plan: &'a [Node],
    node: usize,
    input: &'a mut &'de [u8],
}

impl<'a, 'de> Decoder<'a, 'de> {
    fn at<'b>(&'b mut self, node: usize) -> Decoder<'b, 'de> {
        Decoder {
            plan: self.plan,
            node,
            input: &mut *self.input,
        }
    }
}

impl<'de> de::Deserializer<'de> for Decoder<'_, 'de> {
    type Error = DecodeError;

    fn deserialize_any<V: Visitor<'de>>(mut self, visitor: V) -> DecodeResult<V::Value> {
        let input = &mut *self.input;
        match &self.plan[self.node] {
            Node::Null => visitor.visit_unit(),
            Node::Boolean => match take(input, 1)?[0] {
                0 => visitor.visit_bool(false),
                1 => visitor.visit_bool(true),
                other => Err(DecodeError::custom(format!("invalid Avro boolean {other}"))),
            },
            Node::Int => {
                let value = read_long(input)?;
                visitor.visit_i32(i32::try_from(value).map_err(DecodeError::custom)?)
            }
            Node::Long => visitor.visit_i64(read_long(input)?),
            Node::Float => visitor.visit_f32(f32::from_le_bytes(
                take(input, 4)?.try_into().expect("4 bytes"),
            )),
            Node::Double => visitor.visit_f64(f64::from_le_bytes(
                take(input, 8)?.try_into().expect("8 bytes"),
            )),
            Node::Bytes => visitor.visit_borrowed_bytes(read_bytes(input)?),
            Node::String => visitor.visit_borrowed_str(
                std::str::from_utf8(read_bytes(input)?).map_err(DecodeError::custom)?,
            ),
            Node::Fixed(size) => visitor.visit_borrowed_bytes(take(input, *size)?),
            Node::Enum(symbols) => visitor.visit_str(symbol(symbols, input)?),
            Node::Array(items) => {
                let mut items = Blocks::new(self.plan, *items, input)?;
                let value = visitor.visit_seq(&mut items)?;
                items.finish(value)
            }
            Node::Map(values) => {
                let mut entries = Blocks::new(self.plan, *values, input)?;
                let value = visitor.visit_map(&mut entries)?;
                entries.finish(value)
            }
            Node::Record(fields) => visitor.visit_map(Fields {
                plan: self.plan,
                fields: fields.iter(),
                value: 0,
                input,
            }),
            Node::Union(_) => {
                let branch = union_branch(self.plan, self.node, self.input)?;
                self.at(branch).deserialize_any(visitor)
            }
        }
    }

    fn deserialize_option<V: Visitor<'de>>(mut self, visitor: V) -> DecodeResult<V::Value> {
        let branch = union_branch(self.plan, self.node, self.input)?;
        match self.plan[branch] {
            Node::Null => visitor.visit_none(),
            _ => visitor.visit_some(self.at(branch)),
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> DecodeResult<V::Value> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        mut self,
        _name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> DecodeResult<V::Value> {
        match &self.plan[self.node] {
            Node::Enum(symbols) => {
                visitor.visit_enum(symbol(symbols, self.input)?.into_deserializer())
            }
            Node::String => visitor.visit_enum(
                std::str::from_utf8(read_bytes(self.input)?)
                    .map_err(DecodeError::custom)?
                    .into_deserializer(),
            ),
            Node::Union(branches) => {
                let index = read_long(self.input)?;
                let (variant, branch) = usize::try_from(index)
                    .ok()
                    .and_then(|index| Some((*variants.get(index)?, *branches.get(index)?)))
                    .ok_or_else(|| {
                        DecodeError(format!(
                            "Avro union index {index} has no variant among {variants:?}"
                        ))
                    })?;
                visitor.visit_enum(Variant {
                    name: variant,
                    content: self.at(branch),
                })
            }
            _ => Err(DecodeError::custom("expected an Avro enum or union")),
        }
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf unit unit_struct seq tuple tuple_struct map struct
        identifier ignored_any
    }
}

fn symbol<'s>(symbols: &'s [String], input: &mut &[u8]) -> Result<&'s str> {
    let index = read_long(input)?;
    usize::try_from(index)
        .ok()
        .and_then(|index| symbols.get(index))
        .map(String::as_str)
        .with_context(|| format!("Avro enum index {index} out of range"))
}

/// A record's fields, in writer order, keyed by name.
struct Fields<'a, 'de> {
    plan: &'a [Node],
    fields: std::slice::Iter<'a, (String, usize)>,
    value: usize,
    input: &'a mut &'de [u8],
}

impl<'de> de::MapAccess<'de> for Fields<'_, 'de> {
    type Error = DecodeError;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> DecodeResult<Option<K::Value>> {
        let Some((name, node)) = self.fields.next() else {
            return Ok(None);
        };
        self.value = *node;
        let name: StrDeserializer<'_, DecodeError> = name.as_str().into_deserializer();
        seed.deserialize(name).map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> DecodeResult<V::Value> {
        seed.deserialize(Decoder {
            plan: self.plan,
            node: self.value,
            input: &mut *self.input,
        })
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.fields.len())
    }
}

/// An array's items or a map's entries, read block by block.
struct Blocks<'a, 'de> {
    plan: &'a [Node],
    node: usize,
    remaining: usize,
    done: bool,
    input: &'a mut &'de [u8],
}

impl<'a, 'de> Blocks<'a, 'de> {
    fn new(plan: &'a [Node], node: usize, input: &'a mut &'de [u8]) -> Result<Self> {
        let remaining = block_len(input)?;
        Ok(Self {
            plan,
            node,
            remaining,
            done: remaining == 0,
            input,
        })
    }

    /// Whether another item follows, reading the next block's count once the
    /// current block runs out. A zero count ends the array or map.
    fn has_next(&mut self) -> Result<bool> {
        if self.done {
            return Ok(false);
        }
        if self.remaining == 0 {
            self.remaining = block_len(self.input)?;
            if self.remaining == 0 {
                self.done = true;
                return Ok(false);
            }
        }
        self.remaining -= 1;
        Ok(true)
    }

    /// The bytes after an array or map are only in place once every item has
    /// been read, so a visitor that stops early is an error.
    fn finish<T>(&self, value: T) -> DecodeResult<T> {
        if self.done {
            Ok(value)
        } else {
            Err(DecodeError::custom(
                "Avro array or map was not read to its end",
            ))
        }
    }

    fn decoder(&mut self) -> Decoder<'_, 'de> {
        Decoder {
            plan: self.plan,
            node: self.node,
            input: &mut *self.input,
        }
    }
}

impl<'de> de::SeqAccess<'de> for Blocks<'_, 'de> {
    type Error = DecodeError;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> DecodeResult<Option<T::Value>> {
        if !self.has_next()? {
            return Ok(None);
        }
        seed.deserialize(self.decoder()).map(Some)
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.remaining)
    }
}

impl<'de> de::MapAccess<'de> for Blocks<'_, 'de> {
    type Error = DecodeError;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> DecodeResult<Option<K::Value>> {
        if !self.has_next()? {
            return Ok(None);
        }
        let key = std::str::from_utf8(read_bytes(self.input)?).map_err(DecodeError::custom)?;
        let key: de::value::BorrowedStrDeserializer<'de, DecodeError> =
            de::value::BorrowedStrDeserializer::new(key);
        seed.deserialize(key).map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> DecodeResult<V::Value> {
        seed.deserialize(self.decoder())
    }
}

/// The variant a union's index names, holding that branch's content.
struct Variant<'a, 'de> {
    name: &'static str,
    content: Decoder<'a, 'de>,
}

impl<'a, 'de> de::EnumAccess<'de> for Variant<'a, 'de> {
    type Error = DecodeError;
    type Variant = Decoder<'a, 'de>;

    fn variant_seed<S: DeserializeSeed<'de>>(
        self,
        seed: S,
    ) -> DecodeResult<(S::Value, Self::Variant)> {
        let name: StrDeserializer<'_, DecodeError> = self.name.into_deserializer();
        Ok((seed.deserialize(name)?, self.content))
    }
}

impl<'de> de::VariantAccess<'de> for Decoder<'_, 'de> {
    type Error = DecodeError;

    fn unit_variant(self) -> DecodeResult<()> {
        de::Deserialize::deserialize(self).map(|_: de::IgnoredAny| ())
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> DecodeResult<T::Value> {
        seed.deserialize(self)
    }

    fn tuple_variant<V: Visitor<'de>>(self, _len: usize, visitor: V) -> DecodeResult<V::Value> {
        de::Deserializer::deserialize_any(self, visitor)
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> DecodeResult<V::Value> {
        de::Deserializer::deserialize_any(self, visitor)
    }
}

/// Avro bytes, fixed or decimal, as written. Short values -- hashes,
/// addresses, decimals -- are held inline, so a row a reader decodes and then
/// drops, such as one outside the requested window, costs no allocation.
pub(crate) struct RawBytes(Stored);

enum Stored {
    Inline { len: u8, buf: [u8; INLINE_BYTES] },
    Heap(Vec<u8>),
}

const INLINE_BYTES: usize = 40;

impl RawBytes {
    fn new(bytes: &[u8]) -> Self {
        Self(match u8::try_from(bytes.len()) {
            Ok(len) if bytes.len() <= INLINE_BYTES => {
                let mut buf = [0; INLINE_BYTES];
                buf[..bytes.len()].copy_from_slice(bytes);
                Stored::Inline { len, buf }
            }
            _ => Stored::Heap(bytes.to_vec()),
        })
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        match &self.0 {
            Stored::Inline { len, buf } => &buf[..usize::from(*len)],
            Stored::Heap(bytes) => bytes,
        }
    }
}

impl<'de> de::Deserialize<'de> for RawBytes {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct BytesVisitor;
        impl Visitor<'_> for BytesVisitor {
            type Value = RawBytes;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("Avro bytes")
            }
            fn visit_bytes<E: de::Error>(self, bytes: &[u8]) -> Result<RawBytes, E> {
                Ok(RawBytes::new(bytes))
            }
        }
        deserializer.deserialize_bytes(BytesVisitor)
    }
}

/// An Avro decimal's unscaled value: its two's-complement bytes, converted
/// only when read.
#[derive(serde::Deserialize)]
#[serde(transparent)]
pub(crate) struct UnscaledDecimal(RawBytes);

impl UnscaledDecimal {
    pub(crate) fn value(&self) -> BigInt {
        BigInt::from_signed_bytes_be(self.0.as_slice())
    }

    /// The value when it fits an `i64`, which most do. Converting it from
    /// there gives exactly what the `BigInt` route gives.
    fn small(&self) -> Option<i64> {
        let bytes = self.0.as_slice();
        if bytes.len() > 8 {
            return None;
        }
        let fill = if bytes.first().is_some_and(|byte| byte & 0x80 != 0) {
            0xff
        } else {
            0
        };
        let mut buf = [fill; 8];
        buf[8 - bytes.len()..].copy_from_slice(bytes);
        Some(i64::from_be_bytes(buf))
    }

    /// The value with `scale` decimal places, as replay prices and sizes it.
    pub(crate) fn scaled(&self, scale: i32) -> Result<f64> {
        match self.small() {
            Some(value) => Ok(value as f64 / 10_f64.powi(scale)),
            None => crate::replay::scaled_decimal_to_f64(&self.value(), scale),
        }
    }

    /// The unscaled value in base 10, as raw amounts are carried.
    pub(crate) fn to_decimal_string(&self) -> String {
        match self.small() {
            Some(value) => value.to_string(),
            None => self.value().to_str_radix(10),
        }
    }
}

#[cfg(test)]
impl From<BigInt> for UnscaledDecimal {
    fn from(value: BigInt) -> Self {
        Self(RawBytes::new(&value.to_signed_bytes_be()))
    }
}

/// Avro bytes or fixed, read as `0x`-prefixed hex when asked.
#[derive(serde::Deserialize)]
#[serde(transparent)]
pub(crate) struct Hex(RawBytes);

impl Hex {
    /// The bytes as `hex_data` writes them.
    pub(crate) fn to_hex(&self) -> String {
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        let bytes = self.0.as_slice();
        let mut hex = String::with_capacity(2 + 2 * bytes.len());
        hex.push_str("0x");
        for byte in bytes {
            hex.push(char::from(DIGITS[usize::from(byte >> 4)]));
            hex.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
        }
        hex
    }
}

#[cfg(test)]
#[path = "avro_decode_tests.rs"]
mod tests;
