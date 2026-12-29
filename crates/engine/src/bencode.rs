//! Minimal bencode (BEP 3). Byte strings are `Bytes` slices of the input, so decoding a
//! message never copies payloads.

use bytes::Bytes;
use std::collections::BTreeMap;

/// Deepest nesting accepted. Peers and trackers send us bencode, so recursion must be bounded.
const MAX_DEPTH: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Int(i64),
    Bytes(Bytes),
    List(Vec<Value>),
    Dict(BTreeMap<Bytes, Value>),
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("invalid bencode at byte {0}")]
pub struct Error(pub usize);

impl Value {
    pub fn get(&self, key: &str) -> Option<&Value> {
        match self {
            Value::Dict(d) => d.get(key.as_bytes()),
            _ => None,
        }
    }

    pub fn int(&self) -> Option<i64> {
        match self {
            Value::Int(i) => Some(*i),
            _ => None,
        }
    }

    pub fn bytes(&self) -> Option<&Bytes> {
        match self {
            Value::Bytes(b) => Some(b),
            _ => None,
        }
    }

    pub fn str(&self) -> Option<&str> {
        self.bytes().and_then(|b| std::str::from_utf8(b).ok())
    }

    pub fn list(&self) -> Option<&[Value]> {
        match self {
            Value::List(l) => Some(l),
            _ => None,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(64);
        self.encode_into(&mut out);
        out
    }

    pub fn encode_into(&self, out: &mut Vec<u8>) {
        match self {
            Value::Int(i) => {
                out.push(b'i');
                out.extend_from_slice(i.to_string().as_bytes());
                out.push(b'e');
            }
            Value::Bytes(b) => encode_bytes(b, out),
            Value::List(l) => {
                out.push(b'l');
                for v in l {
                    v.encode_into(out);
                }
                out.push(b'e');
            }
            Value::Dict(d) => {
                out.push(b'd');
                for (k, v) in d {
                    encode_bytes(k, out);
                    v.encode_into(out);
                }
                out.push(b'e');
            }
        }
    }
}

fn encode_bytes(b: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(b.len().to_string().as_bytes());
    out.push(b':');
    out.extend_from_slice(b);
}

/// Builds a dictionary value from string keys.
pub fn dict(entries: impl IntoIterator<Item = (&'static str, Value)>) -> Value {
    Value::Dict(
        entries
            .into_iter()
            .map(|(k, v)| (Bytes::from_static(k.as_bytes()), v))
            .collect(),
    )
}

pub fn bytes(b: &[u8]) -> Value {
    Value::Bytes(Bytes::copy_from_slice(b))
}

struct Parser {
    data: Bytes,
    pos: usize,
}

impl Parser {
    fn peek(&self) -> Result<u8, Error> {
        self.data.get(self.pos).copied().ok_or(Error(self.pos))
    }

    fn integer_until(&mut self, end: u8) -> Result<i64, Error> {
        let start = self.pos;
        let len = memchr::memchr(end, &self.data[start..]).ok_or(Error(start))?;
        let text = std::str::from_utf8(&self.data[start..start + len]).map_err(|_| Error(start))?;
        let value = text.parse::<i64>().map_err(|_| Error(start))?;
        self.pos = start + len + 1;
        Ok(value)
    }

    fn byte_string(&mut self) -> Result<Bytes, Error> {
        let at = self.pos;
        let len = usize::try_from(self.integer_until(b':')?).map_err(|_| Error(at))?;
        let end = self.pos.checked_add(len).ok_or(Error(at))?;
        if end > self.data.len() {
            return Err(Error(at));
        }
        let out = self.data.slice(self.pos..end);
        self.pos = end;
        Ok(out)
    }

    fn value(&mut self, depth: usize) -> Result<Value, Error> {
        if depth > MAX_DEPTH {
            return Err(Error(self.pos));
        }
        match self.peek()? {
            b'i' => {
                self.pos += 1;
                Ok(Value::Int(self.integer_until(b'e')?))
            }
            b'l' => {
                self.pos += 1;
                let mut list = Vec::new();
                while self.peek()? != b'e' {
                    list.push(self.value(depth + 1)?);
                }
                self.pos += 1;
                Ok(Value::List(list))
            }
            b'd' => {
                self.pos += 1;
                let mut map = BTreeMap::new();
                while self.peek()? != b'e' {
                    let key = self.byte_string()?;
                    let value = self.value(depth + 1)?;
                    map.insert(key, value);
                }
                self.pos += 1;
                Ok(Value::Dict(map))
            }
            b'0'..=b'9' => Ok(Value::Bytes(self.byte_string()?)),
            _ => Err(Error(self.pos)),
        }
    }
}

/// Decodes one value and requires the input to end there.
pub fn decode(data: impl Into<Bytes>) -> Result<Value, Error> {
    let data = data.into();
    let total = data.len();
    let (value, used) = decode_prefix(data)?;
    if used != total {
        return Err(Error(used));
    }
    Ok(value)
}

/// Decodes one value from the start of `data` and returns how many bytes it took
/// (`ut_metadata` appends raw metadata after its dictionary).
pub fn decode_prefix(data: impl Into<Bytes>) -> Result<(Value, usize), Error> {
    let mut p = Parser {
        data: data.into(),
        pos: 0,
    };
    let value = p.value(0)?;
    Ok((value, p.pos))
}

/// The exact bytes of the value stored under `key` in a top-level dictionary. The info hash is
/// the SHA-1 of these bytes, so re-encoding is not good enough.
pub fn raw_entry(data: &Bytes, key: &str) -> Option<Bytes> {
    let mut p = Parser {
        data: data.clone(),
        pos: 0,
    };
    if p.peek().ok()? != b'd' {
        return None;
    }
    p.pos += 1;
    while p.peek().ok()? != b'e' {
        let k = p.byte_string().ok()?;
        let start = p.pos;
        p.value(1).ok()?;
        if k == key.as_bytes() {
            return Some(data.slice(start..p.pos));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip() {
        let src = b"d4:infod6:lengthi5e4:name3:abce4:listli-3e0:ee".as_slice();
        let v = decode(Bytes::from_static(src)).unwrap();
        assert_eq!(v.encode(), src);
        assert_eq!(v.get("info").unwrap().get("length").unwrap().int(), Some(5));
        assert_eq!(
            &raw_entry(&Bytes::from_static(src), "info").unwrap()[..],
            b"d6:lengthi5e4:name3:abce"
        );
    }

    #[test]
    fn hostile_input_is_rejected() {
        for bad in [
            "",
            "i12",
            "5:ab",
            "d1:a",
            "le junk",
            "99999999999999999999:x",
            "-1:x",
        ] {
            assert!(decode(Bytes::from(bad.as_bytes().to_vec())).is_err(), "{bad}");
        }
        let deep = "l".repeat(10_000) + &"e".repeat(10_000);
        assert!(decode(Bytes::from(deep)).is_err());
    }
}
