use core::ffi::c_char;
use std::collections::BTreeMap;
use std::fmt;
use std::slice;

use crate::error::{ErrorCode, LatticeError, Result};
use crate::ffi;

/// 16-byte zero-copy slice handle into a content-addressed immutable blob (`BLOBS` B+Tree).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Span {
    pub blob_id: u64,
    pub offset: u32,
    pub length: u32,
}

impl Span {
    pub const fn new(blob_id: u64, offset: u32, length: u32) -> Self {
        Self {
            blob_id,
            offset,
            length,
        }
    }

    /// Derive a narrower zero-copy sub-span within this span's byte bounds.
    pub fn slice(&self, sub_offset: u32, sub_length: u32) -> Result<Self> {
        let end = (sub_offset as u64) + (sub_length as u64);
        if end > (self.length as u64) {
            return Err(LatticeError::new(
                ErrorCode::InvalidArg,
                "slice exceeds Span bounds",
            ));
        }
        Ok(Self {
            blob_id: self.blob_id,
            offset: self.offset + sub_offset,
            length: sub_length,
        })
    }
}

/// Property, parameter, or query cell value in LatticeDB.
#[derive(Debug, Clone, PartialEq, Default)]
pub enum Value {
    #[default]
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Bytes(Vec<u8>),
    Vector(Vec<f32>),
    List(Vec<Value>),
    Map(BTreeMap<String, Value>),
    Span(Span),
}

impl Value {
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_int(&self) -> Option<i64> {
        match self {
            Self::Int(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_float(&self) -> Option<f64> {
        match self {
            Self::Float(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(v) => Some(v.as_str()),
            _ => None,
        }
    }

    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Bytes(v) => Some(v.as_slice()),
            _ => None,
        }
    }

    pub fn as_vector(&self) -> Option<&[f32]> {
        match self {
            Self::Vector(v) => Some(v.as_slice()),
            _ => None,
        }
    }

    pub fn as_list(&self) -> Option<&[Value]> {
        match self {
            Self::List(v) => Some(v.as_slice()),
            _ => None,
        }
    }

    pub fn as_map(&self) -> Option<&BTreeMap<String, Value>> {
        match self {
            Self::Map(v) => Some(v),
            _ => None,
        }
    }

    pub fn as_span(&self) -> Option<Span> {
        match self {
            Self::Span(sp) => Some(*sp),
            _ => None,
        }
    }

    pub(crate) unsafe fn from_ffi(raw: &ffi::lattice_value) -> Self {
        match raw.r#type {
            ffi::LATTICE_VALUE_NULL => Self::Null,
            ffi::LATTICE_VALUE_BOOL => Self::Bool(raw.data.bool_val),
            ffi::LATTICE_VALUE_INT => Self::Int(raw.data.int_val),
            ffi::LATTICE_VALUE_FLOAT => Self::Float(raw.data.float_val),
            ffi::LATTICE_VALUE_STRING => {
                let sv = raw.data.string_val;
                if sv.ptr.is_null() || sv.len == 0 {
                    Self::Str(String::new())
                } else {
                    let bytes = slice::from_raw_parts(sv.ptr as *const u8, sv.len);
                    Self::Str(String::from_utf8_lossy(bytes).into_owned())
                }
            }
            ffi::LATTICE_VALUE_BYTES => {
                let bv = raw.data.bytes_val;
                if bv.ptr.is_null() || bv.len == 0 {
                    Self::Bytes(Vec::new())
                } else {
                    Self::Bytes(slice::from_raw_parts(bv.ptr, bv.len).to_vec())
                }
            }
            ffi::LATTICE_VALUE_VECTOR => {
                let vv = raw.data.vector_val;
                if vv.ptr.is_null() || vv.dimensions == 0 {
                    Self::Vector(Vec::new())
                } else {
                    Self::Vector(slice::from_raw_parts(vv.ptr, vv.dimensions as usize).to_vec())
                }
            }
            ffi::LATTICE_VALUE_LIST => {
                let list_ptr = raw.data.list_val;
                if list_ptr.is_null() {
                    Self::List(Vec::new())
                } else {
                    let list = &*list_ptr;
                    if list.items.is_null() || list.len == 0 {
                        Self::List(Vec::new())
                    } else {
                        let items = slice::from_raw_parts(list.items, list.len);
                        Self::List(items.iter().map(|item| Self::from_ffi(item)).collect())
                    }
                }
            }
            ffi::LATTICE_VALUE_MAP => {
                let map_ptr = raw.data.map_val;
                let mut out = BTreeMap::new();
                if !map_ptr.is_null() {
                    let map = &*map_ptr;
                    if !map.entries.is_null() && map.len > 0 {
                        let entries = slice::from_raw_parts(map.entries, map.len);
                        for entry in entries {
                            let key = if entry.key.is_null() || entry.key_len == 0 {
                                String::new()
                            } else {
                                let kbytes =
                                    slice::from_raw_parts(entry.key as *const u8, entry.key_len);
                                String::from_utf8_lossy(kbytes).into_owned()
                            };
                            out.insert(key, Self::from_ffi(&entry.value));
                        }
                    }
                }
                Self::Map(out)
            }
            ffi::LATTICE_VALUE_SPAN => {
                let sp = raw.data.span_val;
                Self::Span(Span::new(sp.blob_id, sp.offset, sp.length))
            }
            _ => Self::Null,
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => write!(f, "null"),
            Self::Bool(v) => write!(f, "{v}"),
            Self::Int(v) => write!(f, "{v}"),
            Self::Float(v) => write!(f, "{v}"),
            Self::Str(v) => write!(f, "{v}"),
            Self::Bytes(v) => write!(f, "<{} bytes>", v.len()),
            Self::Vector(v) => write!(f, "<vector[{}]>", v.len()),
            Self::List(items) => {
                write!(f, "[")?;
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{item}")?;
                }
                write!(f, "]")
            }
            Self::Map(entries) => {
                write!(f, "{{")?;
                for (i, (k, v)) in entries.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{k}: {v}")?;
                }
                write!(f, "}}")
            }
            Self::Span(sp) => write!(f, "<span:{}:{}:{}>", sp.blob_id, sp.offset, sp.length),
        }
    }
}

impl From<()> for Value {
    fn from(_: ()) -> Self {
        Self::Null
    }
}

impl From<bool> for Value {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

impl From<i64> for Value {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}

impl From<i32> for Value {
    fn from(v: i32) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<i16> for Value {
    fn from(v: i16) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<i8> for Value {
    fn from(v: i8) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<u32> for Value {
    fn from(v: u32) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<u16> for Value {
    fn from(v: u16) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<u8> for Value {
    fn from(v: u8) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<usize> for Value {
    fn from(v: usize) -> Self {
        Self::Int(v as i64)
    }
}

impl From<f64> for Value {
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}

impl From<f32> for Value {
    fn from(v: f32) -> Self {
        Self::Float(f64::from(v))
    }
}

impl From<String> for Value {
    fn from(v: String) -> Self {
        Self::Str(v)
    }
}

impl From<&str> for Value {
    fn from(v: &str) -> Self {
        Self::Str(v.to_owned())
    }
}

impl From<&String> for Value {
    fn from(v: &String) -> Self {
        Self::Str(v.clone())
    }
}

impl From<Vec<u8>> for Value {
    fn from(v: Vec<u8>) -> Self {
        Self::Bytes(v)
    }
}

impl From<&[u8]> for Value {
    fn from(v: &[u8]) -> Self {
        Self::Bytes(v.to_vec())
    }
}

impl From<Vec<f32>> for Value {
    fn from(v: Vec<f32>) -> Self {
        Self::Vector(v)
    }
}

impl From<&[f32]> for Value {
    fn from(v: &[f32]) -> Self {
        Self::Vector(v.to_vec())
    }
}

impl<const N: usize> From<[f32; N]> for Value {
    fn from(v: [f32; N]) -> Self {
        Self::Vector(v.to_vec())
    }
}

impl From<Vec<Value>> for Value {
    fn from(v: Vec<Value>) -> Self {
        Self::List(v)
    }
}

impl From<BTreeMap<String, Value>> for Value {
    fn from(v: BTreeMap<String, Value>) -> Self {
        Self::Map(v)
    }
}

impl From<Span> for Value {
    fn from(v: Span) -> Self {
        Self::Span(v)
    }
}

impl<T> From<Option<T>> for Value
where
    Value: From<T>,
{
    fn from(opt: Option<T>) -> Self {
        match opt {
            Some(v) => Value::from(v),
            None => Value::Null,
        }
    }
}

/// Pinning arena keeping heap-allocated list/map containers alive at stable
/// addresses across an FFI call borrowing `ffi::lattice_value` trees.
/// (`Box` elements ensure pushing into the outer `Vec` never invalidates raw pointers.)
#[allow(clippy::vec_box)]
#[derive(Default)]
pub(crate) struct ValueArena {
    list_items: Vec<Box<[ffi::lattice_value]>>,
    lists: Vec<Box<ffi::lattice_list>>,
    map_entries: Vec<Box<[ffi::lattice_map_entry]>>,
    maps: Vec<Box<ffi::lattice_map>>,
}

impl ValueArena {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn encode(&mut self, val: &Value) -> ffi::lattice_value {
        match val {
            Value::Null => ffi::lattice_value {
                r#type: ffi::LATTICE_VALUE_NULL,
                data: ffi::lattice_value_data { int_val: 0 },
            },
            Value::Bool(b) => ffi::lattice_value {
                r#type: ffi::LATTICE_VALUE_BOOL,
                data: ffi::lattice_value_data { bool_val: *b },
            },
            Value::Int(i) => ffi::lattice_value {
                r#type: ffi::LATTICE_VALUE_INT,
                data: ffi::lattice_value_data { int_val: *i },
            },
            Value::Float(fl) => ffi::lattice_value {
                r#type: ffi::LATTICE_VALUE_FLOAT,
                data: ffi::lattice_value_data { float_val: *fl },
            },
            Value::Str(s) => ffi::lattice_value {
                r#type: ffi::LATTICE_VALUE_STRING,
                data: ffi::lattice_value_data {
                    string_val: ffi::lattice_string_val {
                        ptr: if s.is_empty() {
                            core::ptr::null()
                        } else {
                            s.as_ptr() as *const c_char
                        },
                        len: s.len(),
                    },
                },
            },
            Value::Bytes(b) => ffi::lattice_value {
                r#type: ffi::LATTICE_VALUE_BYTES,
                data: ffi::lattice_value_data {
                    bytes_val: ffi::lattice_bytes_val {
                        ptr: if b.is_empty() {
                            core::ptr::null()
                        } else {
                            b.as_ptr()
                        },
                        len: b.len(),
                    },
                },
            },
            Value::Vector(v) => ffi::lattice_value {
                r#type: ffi::LATTICE_VALUE_VECTOR,
                data: ffi::lattice_value_data {
                    vector_val: ffi::lattice_vector_val {
                        ptr: if v.is_empty() {
                            core::ptr::null()
                        } else {
                            v.as_ptr()
                        },
                        dimensions: v.len() as u32,
                    },
                },
            },
            Value::List(items) => {
                let mut encoded_items: Box<[ffi::lattice_value]> =
                    items.iter().map(|it| self.encode(it)).collect();
                let len = encoded_items.len();
                let items_ptr = if len == 0 {
                    core::ptr::null_mut()
                } else {
                    encoded_items.as_mut_ptr()
                };
                self.list_items.push(encoded_items);
                let mut list_box = Box::new(ffi::lattice_list {
                    items: items_ptr,
                    len,
                });
                let list_ptr: *mut ffi::lattice_list = &mut *list_box;
                self.lists.push(list_box);
                ffi::lattice_value {
                    r#type: ffi::LATTICE_VALUE_LIST,
                    data: ffi::lattice_value_data { list_val: list_ptr },
                }
            }
            Value::Map(entries) => {
                let mut encoded_entries: Box<[ffi::lattice_map_entry]> = entries
                    .iter()
                    .map(|(k, v)| ffi::lattice_map_entry {
                        key: if k.is_empty() {
                            core::ptr::null()
                        } else {
                            k.as_ptr() as *const c_char
                        },
                        key_len: k.len(),
                        value: self.encode(v),
                    })
                    .collect();
                let len = encoded_entries.len();
                let entries_ptr = if len == 0 {
                    core::ptr::null_mut()
                } else {
                    encoded_entries.as_mut_ptr()
                };
                self.map_entries.push(encoded_entries);
                let mut map_box = Box::new(ffi::lattice_map {
                    entries: entries_ptr,
                    len,
                });
                let map_ptr: *mut ffi::lattice_map = &mut *map_box;
                self.maps.push(map_box);
                ffi::lattice_value {
                    r#type: ffi::LATTICE_VALUE_MAP,
                    data: ffi::lattice_value_data { map_val: map_ptr },
                }
            }
            Value::Span(sp) => ffi::lattice_value {
                r#type: ffi::LATTICE_VALUE_SPAN,
                data: ffi::lattice_value_data {
                    span_val: ffi::lattice_span {
                        blob_id: sp.blob_id,
                        offset: sp.offset,
                        length: sp.length,
                    },
                },
            },
        }
    }
}

pub(crate) type DecodedLpr1 = (Vec<String>, Vec<BTreeMap<String, Value>>);

/// Decode a packed `LPR1` binary result buffer into `(columns, rows)`.
pub(crate) fn decode_lpr1(buf: &[u8]) -> Result<DecodedLpr1> {
    if buf.len() < 16 {
        return Err(LatticeError::new(
            ErrorCode::Corruption,
            "packed LPR1 query result truncated header",
        ));
    }
    let magic = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let version = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]);
    if magic != ffi::LATTICE_PACKED_RESULT_MAGIC || version != ffi::LATTICE_PACKED_RESULT_VERSION {
        return Err(LatticeError::new(
            ErrorCode::Corruption,
            format!("unexpected LPR1 header magic=0x{magic:08x} version={version}"),
        ));
    }
    let col_count = u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]) as usize;
    let row_count = u32::from_le_bytes([buf[12], buf[13], buf[14], buf[15]]) as usize;
    let mut pos = 16usize;

    let mut columns = Vec::with_capacity(col_count);
    for _ in 0..col_count {
        let len = read_u32(buf, &mut pos)? as usize;
        let bytes = read_slice(buf, &mut pos, len)?;
        columns.push(String::from_utf8_lossy(bytes).into_owned());
    }

    let mut rows = Vec::with_capacity(row_count);
    for _ in 0..row_count {
        let mut row = BTreeMap::new();
        for col in &columns {
            let val = decode_lpr1_value(buf, &mut pos)?;
            row.insert(col.clone(), val);
        }
        rows.push(row);
    }

    Ok((columns, rows))
}

fn read_slice<'a>(buf: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8]> {
    let end = pos
        .checked_add(len)
        .ok_or_else(|| LatticeError::new(ErrorCode::Corruption, "LPR1 length overflow"))?;
    if end > buf.len() {
        return Err(LatticeError::new(
            ErrorCode::Corruption,
            "LPR1 buffer truncated",
        ));
    }
    let out = &buf[*pos..end];
    *pos = end;
    Ok(out)
}

fn read_u32(buf: &[u8], pos: &mut usize) -> Result<u32> {
    let s = read_slice(buf, pos, 4)?;
    Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

fn decode_lpr1_value(buf: &[u8], pos: &mut usize) -> Result<Value> {
    let tag = read_slice(buf, pos, 1)?[0] as i32;
    match tag {
        ffi::LATTICE_VALUE_NULL => Ok(Value::Null),
        ffi::LATTICE_VALUE_BOOL => {
            let b = read_slice(buf, pos, 1)?[0];
            Ok(Value::Bool(b != 0))
        }
        ffi::LATTICE_VALUE_INT => {
            let s = read_slice(buf, pos, 8)?;
            Ok(Value::Int(i64::from_le_bytes([
                s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
            ])))
        }
        ffi::LATTICE_VALUE_FLOAT => {
            let s = read_slice(buf, pos, 8)?;
            Ok(Value::Float(f64::from_le_bytes([
                s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
            ])))
        }
        ffi::LATTICE_VALUE_STRING => {
            let len = read_u32(buf, pos)? as usize;
            let bytes = read_slice(buf, pos, len)?;
            Ok(Value::Str(String::from_utf8_lossy(bytes).into_owned()))
        }
        ffi::LATTICE_VALUE_BYTES => {
            let len = read_u32(buf, pos)? as usize;
            let bytes = read_slice(buf, pos, len)?;
            Ok(Value::Bytes(bytes.to_vec()))
        }
        ffi::LATTICE_VALUE_VECTOR => {
            let dims = read_u32(buf, pos)? as usize;
            let bytes = read_slice(buf, pos, dims.saturating_mul(4))?;
            let mut vec = Vec::with_capacity(dims);
            for chunk in bytes.chunks_exact(4) {
                vec.push(f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]));
            }
            Ok(Value::Vector(vec))
        }
        ffi::LATTICE_VALUE_LIST => {
            let count = read_u32(buf, pos)? as usize;
            let mut items = Vec::with_capacity(count);
            for _ in 0..count {
                items.push(decode_lpr1_value(buf, pos)?);
            }
            Ok(Value::List(items))
        }
        ffi::LATTICE_VALUE_MAP => {
            let count = read_u32(buf, pos)? as usize;
            let mut map = BTreeMap::new();
            for _ in 0..count {
                let key_len = read_u32(buf, pos)? as usize;
                let key_bytes = read_slice(buf, pos, key_len)?;
                let key = String::from_utf8_lossy(key_bytes).into_owned();
                let val = decode_lpr1_value(buf, pos)?;
                map.insert(key, val);
            }
            Ok(Value::Map(map))
        }
        ffi::LATTICE_VALUE_SPAN => {
            let s = read_slice(buf, pos, 16)?;
            let blob_id = u64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]);
            let offset = u32::from_le_bytes([s[8], s[9], s[10], s[11]]);
            let length = u32::from_le_bytes([s[12], s[13], s[14], s[15]]);
            Ok(Value::Span(Span::new(blob_id, offset, length)))
        }
        other => Err(LatticeError::new(
            ErrorCode::Corruption,
            format!("unknown LPR1 value tag {other}"),
        )),
    }
}
