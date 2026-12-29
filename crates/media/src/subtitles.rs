//! Text subtitles, embedded or beside the film, turned into plain timed cues.

#[derive(Debug, Clone, PartialEq)]
pub struct Cue {
    /// Seconds.
    pub start: f64,
    pub end: f64,
    pub text: String,
    /// Shown at the top, usually because it translates a sign or must not cover one.
    pub top: bool,
}

/// The text of one embedded block and whether it belongs at the top of the picture.
/// `None` for picture subtitles and unknown formats.
pub fn block_text(codec: &str, data: &[u8]) -> Option<(String, bool)> {
    let text = String::from_utf8_lossy(data);
    let (text, top) = match codec {
        "S_TEXT/UTF8" => clean(&text),
        // ReadOrder, Layer, Style, Name, MarginL, MarginR, MarginV, Effect, Text
        "S_TEXT/ASS" | "S_TEXT/SSA" => clean(text.splitn(9, ',').nth(8)?),
        _ => return None,
    };
    (!text.is_empty()).then_some((text, top))
}

/// Longest text of one cue that is looked at: nothing a viewer could read is longer.
const MAX_CUE: usize = 64 * 1024;

/// Keeps italics and bold, as `<i>` and `<b>` and nothing else, and notes text meant for the
/// top of the picture (`\an7`–`\an9`). Other styling and vector drawings are left out.
fn clean(text: &str) -> (String, bool) {
    let text = &text[..text.floor_char_boundary(MAX_CUE)];
    let text = text.replace("\\N", "\n").replace("\\n", "\n").replace("\\h", " ").replace('\r', "");
    let mut out = String::with_capacity(text.len());
    let (mut top, mut drawing) = (false, false);
    let mut rest = text.as_str();
    // Once no closing bracket is left there is none for any later opening one either.
    let (mut braces, mut angles) = (true, true);
    while let Some(at) = rest.find(['{', '<']) {
        if !drawing {
            out.push_str(&rest[..at]);
        }
        rest = &rest[at..];
        let close = if rest.starts_with('{') { '}' } else { '>' };
        let closable = if close == '}' { &mut braces } else { &mut angles };
        let end = if *closable { rest.find(close) } else { None };
        *closable = end.is_some();
        let Some(end) = end else {
            // A lone bracket is just a character.
            out.push_str(&rest[..1]);
            rest = &rest[1..];
            continue;
        };
        let tag = &rest[1..end];
        if close == '>' {
            let tag = tag.to_ascii_lowercase();
            if matches!(tag.as_str(), "i" | "/i" | "b" | "/b") {
                out.push_str(&format!("<{tag}>"));
            }
        } else {
            for option in tag.split('\\').skip(1) {
                match option {
                    "i1" => out.push_str("<i>"),
                    "i0" => out.push_str("</i>"),
                    "b1" | "b700" => out.push_str("<b>"),
                    "b0" => out.push_str("</b>"),
                    "an7" | "an8" | "an9" => top = true,
                    _ => {
                        if let Some(scale) = option.strip_prefix('p').and_then(|s| s.parse::<u8>().ok()) {
                            drawing = scale > 0;
                        }
                    }
                }
            }
        }
        rest = &rest[end + 1..];
    }
    if !drawing {
        out.push_str(rest);
    }
    let bare = ["<i>", "</i>", "<b>", "</b>"].iter().fold(out.clone(), |text, tag| text.replace(tag, ""));
    if bare.trim().is_empty() {
        out.clear();
    }
    (out.trim().to_string(), top)
}

/// Bytes of a subtitle file in whichever encoding it was saved.
pub fn decode(data: &[u8]) -> String {
    if let Some(rest) = data.strip_prefix(&[0xef, 0xbb, 0xbf]) {
        return String::from_utf8_lossy(rest).into_owned();
    }
    for (mark, big) in [([0xff, 0xfe], false), ([0xfe, 0xff], true)] {
        if let Some(rest) = data.strip_prefix(&mark) {
            let units = rest.chunks_exact(2).map(|p| {
                let pair = [p[0], p[1]];
                if big {
                    u16::from_be_bytes(pair)
                } else {
                    u16::from_le_bytes(pair)
                }
            });
            return char::decode_utf16(units).map(|c| c.unwrap_or('\u{fffd}')).collect();
        }
    }
    match std::str::from_utf8(data) {
        Ok(text) => text.to_string(),
        // Older Ukrainian and Russian releases.
        Err(_) => data.iter().map(|&b| windows_1251(b)).collect(),
    }
}

fn windows_1251(byte: u8) -> char {
    const HIGH: &str = "ЂЃ‚ѓ„…†‡€‰Љ‹ЊЌЋЏђ‘’“”•–—\u{98}™љ›њќћџ\u{a0}ЎўЈ¤Ґ¦§Ё©Є«¬\u{ad}®Ї°±Ііґµ¶·ё№є»јЅѕї";
    match byte {
        0..=0x7f => byte as char,
        0x80..=0xbf => HIGH.chars().nth(byte as usize - 0x80).unwrap_or('\u{fffd}'),
        _ => char::from_u32(0x410 + (byte - 0xc0) as u32).unwrap_or('\u{fffd}'),
    }
}

fn timestamp(text: &str) -> Option<f64> {
    let mut seconds = 0.0;
    for part in text.trim().split(':') {
        let value: f64 = part.replace(',', ".").parse().ok()?;
        seconds = seconds * 60.0 + value;
    }
    Some(seconds)
}

/// Cues of an `.srt` or `.vtt` file.
pub fn parse_srt(text: &str) -> Vec<Cue> {
    let text = text.replace("\r\n", "\n");
    let mut cues = Vec::new();
    for block in text.split("\n\n") {
        let mut lines = block.lines().skip_while(|l| !l.contains("-->"));
        let Some((start, end)) = lines.next().and_then(|l| l.split_once("-->")) else { continue };
        let end = end.split_whitespace().next().unwrap_or("");
        let (Some(start), Some(end)) = (timestamp(start), timestamp(end)) else { continue };
        let (text, top) = clean(&lines.collect::<Vec<_>>().join("\n"));
        if !text.is_empty() && end > start {
            cues.push(Cue { start, end, text, top });
        }
    }
    cues
}

/// Cues of an `.ass` or `.ssa` file.
pub fn parse_ass(text: &str) -> Vec<Cue> {
    let mut cues: Vec<Cue> = text
        .lines()
        .filter_map(|line| line.strip_prefix("Dialogue:"))
        .filter_map(|line| {
            // Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text
            let fields: Vec<&str> = line.splitn(10, ',').collect();
            let (text, top) = clean(fields.get(9)?);
            let (start, end) = (timestamp(fields.get(1)?)?, timestamp(fields.get(2)?)?);
            (!text.is_empty() && end > start).then_some(Cue { start, end, text, top })
        })
        .collect();
    cues.sort_by(|a, b| a.start.total_cmp(&b.start));
    cues
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn srt_in_an_old_encoding() {
        // "Привіт" in windows-1251, with a tag and Windows line ends.
        let data = [
            b"1\r\n00:00:01,500 --> 00:00:03,000\r\n<i>".as_slice(),
            &[0xcf, 0xf0, 0xe8, 0xe2, 0xb3, 0xf2],
            b"</i>\r\n\r\n2\r\n00:01:00,000 --> 00:01:02,000 X1:0\r\nOK\r\n",
        ]
        .concat();
        let cues = parse_srt(&decode(&data));
        assert_eq!(cues.len(), 2);
        assert_eq!(cues[0], Cue { start: 1.5, end: 3.0, text: "<i>Привіт</i>".into(), top: false });
        assert_eq!(cues[1].start, 60.0);
    }

    #[test]
    fn a_hostile_line_is_cleaned_at_once() {
        let started = std::time::Instant::now();
        for bracket in ["<", "{"] {
            let text = bracket.repeat(8 << 20);
            assert!(block_text("S_TEXT/UTF8", text.as_bytes()).unwrap().0.len() <= MAX_CUE);
        }
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
    }

    #[test]
    fn ass_keeps_italics_and_position_only() {
        let cues = parse_ass("Dialogue: 0,0:00:02.00,0:00:04.50,Default,,0,0,0,,{\\an8}Так, звісно\\Nдалі");
        assert_eq!(cues, [Cue { start: 2.0, end: 4.5, text: "Так, звісно\nдалі".into(), top: true }]);
        let styled = "0,0,Default,,0,0,0,,{\\fad(1,2)\\i1}Ні{\\i0} 1 < 2";
        assert_eq!(block_text("S_TEXT/ASS", styled.as_bytes()), Some(("<i>Ні</i> 1 < 2".into(), false)));
        let drawing = "0,0,Default,,0,0,0,,{\\p1}m 0 0 l 10 10{\\p0}";
        assert_eq!(block_text("S_TEXT/ASS", drawing.as_bytes()), None);
        assert_eq!(block_text("S_HDMV/PGS", b"x"), None);
    }
}
