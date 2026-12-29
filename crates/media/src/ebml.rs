//! Just enough EBML: variable-length integers and element headers.

/// Size field of an element whose length was not known when it was written.
pub const UNKNOWN: u64 = u64::MAX;

/// An element ID keeps its length marker, as in the specification.
pub fn id(data: &[u8]) -> Option<(u32, usize)> {
    let first = *data.first()?;
    let length = first.leading_zeros() as usize + 1;
    if length > 4 || data.len() < length {
        return None;
    }
    let value = data[..length].iter().fold(0u32, |v, &b| (v << 8) | b as u32);
    Some((value, length))
}

/// A variable-length integer without its marker. All ones means "unknown".
pub fn vint(data: &[u8]) -> Option<(u64, usize)> {
    let first = *data.first()?;
    let length = first.leading_zeros() as usize + 1;
    if length > 8 || data.len() < length {
        return None;
    }
    let mask = 0xffu64 >> length;
    let value = data[1..length]
        .iter()
        .fold(first as u64 & mask, |v, &b| (v << 8) | b as u64);
    let ones = (1u64 << (7 * length)) - 1;
    Some((if value == ones { UNKNOWN } else { value }, length))
}

/// Signed variant used by EBML lacing.
pub fn signed_vint(data: &[u8]) -> Option<(i64, usize)> {
    let (value, length) = vint(data)?;
    let bias = (1i64 << (7 * length - 1)) - 1;
    Some((i64::try_from(value).ok()? - bias, length))
}

/// ID, body size and header length.
pub fn header(data: &[u8]) -> Option<(u32, u64, usize)> {
    let (id, a) = id(data)?;
    let (size, b) = vint(&data[a..])?;
    Some((id, size, a + b))
}

/// The children of a master element held in memory. Stops at the first damaged or truncated
/// child.
pub struct Elements<'a> {
    data: &'a [u8],
    pub position: usize,
}

impl<'a> Elements<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Elements { data, position: 0 }
    }
}

impl<'a> Iterator for Elements<'a> {
    type Item = (u32, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        let rest = self.data.get(self.position..)?;
        let (id, size, head) = header(rest)?;
        let size = usize::try_from(size).ok()?;
        let body = rest.get(head..head.checked_add(size)?)?;
        self.position += head + size;
        Some((id, body))
    }
}

pub fn uint(data: &[u8]) -> u64 {
    data.iter().take(8).fold(0, |v, &b| (v << 8) | b as u64)
}

pub fn float(data: &[u8]) -> f64 {
    match data.len() {
        4 => f32::from_be_bytes(data.try_into().expect("length checked")) as f64,
        8 => f64::from_be_bytes(data.try_into().expect("length checked")),
        _ => 0.0,
    }
}

pub fn text(data: &[u8]) -> String {
    String::from_utf8_lossy(data).trim_end_matches('\0').to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integers_and_headers() {
        assert_eq!(vint(&[0x81]), Some((1, 1)));
        assert_eq!(vint(&[0x40, 0x02]), Some((2, 2)));
        assert_eq!(vint(&[0x01, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]), Some((UNKNOWN, 8)));
        assert_eq!(vint(&[0x00]), None);
        assert_eq!(id(&[0x1a, 0x45, 0xdf, 0xa3]), Some((0x1a45dfa3, 4)));
        assert_eq!(signed_vint(&[0xbf]), Some((0, 1)));
        assert_eq!(header(&[0xa3, 0x83, 1, 2, 3]), Some((0xa3, 3, 2)));
        let data = [0xe7, 0x81, 5, 0xa3, 0x88, 1];
        let got: Vec<_> = Elements::new(&data).collect();
        assert_eq!(got, [(0xe7, &[5u8][..])]);
    }
}
