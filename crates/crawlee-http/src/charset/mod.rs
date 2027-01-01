//! [`Charset`]: the character encodings responses are decoded from.
//!
//! A label is looked up as browsers do, with the WHATWG Encoding Standard, and otherwise with the
//! labels of `iconv-lite` (and Node), which Crawlee for JS decodes with: the DOS, Mac and other
//! single-byte code pages, UTF-32, CESU-8 and UTF-7.

use std::borrow::Cow;
use std::fmt;
use std::sync::OnceLock;

use encoding_rs::{Encoding, UTF_8};

mod tables;

/// What an `iconv-lite` label resolves to.
#[derive(Clone, Copy, Debug)]
enum Codec {
    /// The WHATWG encoding of this name.
    Whatwg(&'static str),
    /// The single-byte encoding at this index of [`tables::SINGLE_BYTE`].
    SingleByte(usize),
    Utf32Le,
    Utf32Be,
    /// UTF-32 of the byte order its byte order mark, or its first characters, show.
    Utf32,
    Cesu8,
    Utf7,
    /// UTF-7 of IMAP mailbox names (RFC 3501): `&` shifts, `,` stands for `/`.
    Utf7Imap,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Repr {
    Whatwg(&'static Encoding),
    SingleByte(usize),
    /// `None`: detected.
    Utf32 {
        big_endian: Option<bool>,
    },
    Cesu8,
    Utf7 {
        imap: bool,
    },
}

/// A character encoding of response bodies.
///
/// The second field is its label if that is one of Node's `Buffer` encodings, which Crawlee for
/// JS reads a body in as it is, where it transcodes the others to UTF-8.
#[derive(Clone, Copy)]
pub struct Charset(Repr, Option<&'static str>);

impl PartialEq for Charset {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl Eq for Charset {}

/// The label, if it is one `Buffer.isEncoding(label)` accepts that names a character encoding.
fn buffer_encoding(label: &str) -> Option<&'static str> {
    ["utf8", "utf-8", "ascii", "latin1", "binary", "ucs2", "ucs-2", "utf16le", "utf-16le"]
        .into_iter()
        .find(|encoding| label.eq_ignore_ascii_case(encoding))
}

impl Charset {
    /// UTF-8.
    pub fn utf_8() -> Self {
        Charset(Repr::Whatwg(UTF_8), Some("utf-8"))
    }

    /// The encoding of a `charset` label: as the WHATWG Encoding Standard resolves it (browsers),
    /// else as `iconv-lite` does (Crawlee for JS). `None` for a label neither knows.
    pub fn for_label(label: &str) -> Option<Self> {
        let label = label.trim();
        let buffer_encoding = buffer_encoding(label);
        if let Some(encoding) = Encoding::for_label(label.as_bytes()) {
            return Some(Charset(Repr::Whatwg(encoding), buffer_encoding));
        }
        // `iconv._canonicalizeEncoding`: lowercase, without a `:1234` suffix, alphanumerics only.
        let lower = label.to_ascii_lowercase();
        let without_year = match lower.rsplit_once(':') {
            Some((head, tail)) if tail.len() == 4 && tail.bytes().all(|b| b.is_ascii_digit()) => head,
            _ => &lower,
        };
        let key: String = without_year.chars().filter(char::is_ascii_alphanumeric).collect();
        let index = tables::LABELS.binary_search_by(|(label, _)| label.cmp(&key.as_str())).ok()?;
        Some(Charset(
            match tables::LABELS[index].1 {
                Codec::Whatwg(name) => Repr::Whatwg(Encoding::for_label(name.as_bytes())?),
                Codec::SingleByte(table) => Repr::SingleByte(table),
                Codec::Utf32Le => Repr::Utf32 { big_endian: Some(false) },
                Codec::Utf32Be => Repr::Utf32 { big_endian: Some(true) },
                Codec::Utf32 => Repr::Utf32 { big_endian: None },
                Codec::Cesu8 => Repr::Cesu8,
                Codec::Utf7 => Repr::Utf7 { imap: false },
                Codec::Utf7Imap => Repr::Utf7 { imap: true },
            },
            buffer_encoding,
        ))
    }

    /// The name of the encoding: the WHATWG one, or the one `iconv-lite` gives it.
    pub fn name(&self) -> &'static str {
        match self.0 {
            Repr::Whatwg(encoding) => encoding.name(),
            Repr::SingleByte(table) => tables::SINGLE_BYTE[table].0,
            Repr::Utf32 { big_endian: Some(false) } => "utf32le",
            Repr::Utf32 { big_endian: Some(true) } => "utf32be",
            Repr::Utf32 { big_endian: None } => "utf32",
            Repr::Cesu8 => "cesu8",
            Repr::Utf7 { imap: false } => "utf7",
            Repr::Utf7 { imap: true } => "utf7imap",
        }
    }

    /// The WHATWG encoding this is, if it is one.
    pub fn encoding(&self) -> Option<&'static Encoding> {
        match self.0 {
            Repr::Whatwg(encoding) => Some(encoding),
            _ => None,
        }
    }

    /// Whether Crawlee for JS reads a body in this encoding as it is: its label is one of Node's
    /// `Buffer` encodings (`utf8`, `latin1`, `ascii`, `utf16le`, …). Bodies in the others are
    /// transcoded to UTF-8.
    pub fn is_buffer_encoding(&self) -> bool {
        self.1.is_some()
    }

    /// The label of an encoding that [`is_buffer_encoding`](Self::is_buffer_encoding).
    pub(crate) fn buffer_encoding(&self) -> Option<&'static str> {
        self.1
    }

    pub fn is_utf_8(&self) -> bool {
        self.0 == Repr::Whatwg(UTF_8)
    }

    /// Decodes `bytes`, replacing what does not decode with U+FFFD. A WHATWG encoding sniffs a
    /// byte order mark first, as browsers do; the others drop a leading one, as `iconv-lite` does.
    pub fn decode<'a>(&self, bytes: &'a [u8]) -> Cow<'a, str> {
        match self.0 {
            Repr::Whatwg(encoding) => encoding.decode(bytes).0,
            Repr::SingleByte(table) => {
                let chars = &single_byte_tables()[table];
                Cow::Owned(bytes.iter().map(|&byte| chars[usize::from(byte)]).collect())
            }
            Repr::Utf32 { big_endian } => Cow::Owned(strip_bom(decode_utf32(bytes, big_endian))),
            Repr::Cesu8 => Cow::Owned(strip_bom(decode_cesu8(bytes))),
            Repr::Utf7 { imap } => Cow::Owned(decode_utf7(bytes, imap)),
        }
    }
}

impl Default for Charset {
    fn default() -> Self {
        Self::utf_8()
    }
}

impl From<&'static Encoding> for Charset {
    fn from(encoding: &'static Encoding) -> Self {
        Charset(Repr::Whatwg(encoding), buffer_encoding(encoding.name()))
    }
}

impl fmt::Debug for Charset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

fn single_byte_tables() -> &'static [[char; 256]] {
    static TABLES: OnceLock<Vec<[char; 256]>> = OnceLock::new();
    TABLES.get_or_init(|| {
        tables::SINGLE_BYTE
            .iter()
            .map(|(_, chars)| {
                let mut table = ['\u{FFFD}'; 256];
                for (slot, char) in table.iter_mut().zip(chars.chars()) {
                    *slot = char;
                }
                table
            })
            .collect()
    })
}

fn strip_bom(text: String) -> String {
    match text.strip_prefix('\u{FEFF}') {
        Some(rest) => rest.to_owned(),
        None => text,
    }
}

/// The byte order of UTF-32 without a stated one (`detectEncoding` of `iconv-lite`): a byte
/// order mark, else the order that reads more of the first 100 characters as BMP characters and
/// fewer as invalid; little-endian when that is a tie.
fn detect_utf32_big_endian(bytes: &[u8]) -> bool {
    match bytes {
        [0xFF, 0xFE, 0, 0, ..] => return false,
        [0, 0, 0xFE, 0xFF, ..] => return true,
        _ => {}
    }
    let (mut score_be, mut score_le) = (0i32, 0i32);
    for b in bytes.as_chunks::<4>().0.iter().take(100) {
        if b[0] != 0 || b[1] > 0x10 {
            score_be -= 1;
        }
        if b[3] != 0 || b[2] > 0x10 {
            score_le -= 1;
        }
        if b[0] == 0 && b[1] == 0 && (b[2] != 0 || b[3] != 0) {
            score_be += 1;
        }
        if (b[0] != 0 || b[1] != 0) && b[2] == 0 && b[3] == 0 {
            score_le += 1;
        }
    }
    score_be > score_le
}

fn decode_utf32(bytes: &[u8], big_endian: Option<bool>) -> String {
    let big_endian = big_endian.unwrap_or_else(|| detect_utf32_big_endian(bytes));
    let (chunks, remainder) = bytes.as_chunks::<4>();
    let incomplete = !remainder.is_empty();
    let mut text: String = chunks
        .iter()
        .map(|&b| {
            let code = if big_endian { u32::from_be_bytes(b) } else { u32::from_le_bytes(b) };
            char::from_u32(code).unwrap_or('\u{FFFD}')
        })
        .collect();
    if incomplete {
        text.push('\u{FFFD}');
    }
    text
}

/// CESU-8 as `iconv-lite` decodes it: UTF-8 of UTF-16 code units, so a character beyond the BMP
/// is two 3-byte surrogates; `C0 80` is NUL (Modified UTF-8).
fn decode_cesu8(bytes: &[u8]) -> String {
    let mut units: Vec<u16> = Vec::with_capacity(bytes.len());
    let (mut acc, mut cont_bytes, mut acc_bytes) = (0u32, 0u8, 0u8);
    for &byte in bytes {
        if byte & 0xC0 != 0x80 {
            if cont_bytes > 0 {
                units.push(0xFFFD);
                cont_bytes = 0;
            }
            match byte {
                0..0x80 => units.push(u16::from(byte)),
                0x80..0xE0 => (acc, cont_bytes, acc_bytes) = (u32::from(byte & 0x1F), 1, 1),
                0xE0..0xF0 => (acc, cont_bytes, acc_bytes) = (u32::from(byte & 0x0F), 2, 1),
                _ => units.push(0xFFFD),
            }
        } else if cont_bytes > 0 {
            acc = (acc << 6) | u32::from(byte & 0x3F);
            cont_bytes -= 1;
            acc_bytes += 1;
            if cont_bytes == 0 {
                let overlong = (acc_bytes == 2 && acc < 0x80 && acc > 0) || (acc_bytes == 3 && acc < 0x800);
                units.push(if overlong { 0xFFFD } else { acc as u16 });
            }
        } else {
            units.push(0xFFFD);
        }
    }
    if cont_bytes > 0 {
        units.push(0xFFFD);
    }
    String::from_utf16_lossy(&units)
}

/// UTF-7 as `iconv-lite` decodes it (RFC 2152, or RFC 3501 for IMAP): direct characters as ASCII,
/// and after a `+` (`&`) base64 of UTF-16BE up to the first other byte, which a `-` ends without
/// being written; `+-` (`&-`) is the shift character itself. Each base64 run is decoded on its own,
/// dropping an odd last byte and a leading byte order mark. A run left open at the end is decoded
/// in two parts, the whole groups of 8 characters and the rest, as the decoder's `write` and `end`
/// do; the output of `write` drops a leading byte order mark once more.
fn decode_utf7(bytes: &[u8], imap: bool) -> String {
    let shift = if imap { b'&' } else { b'+' };
    let is_base64 = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'+' || byte == b'/' || (imap && byte == b',');
    let ascii = |units: &mut Vec<u16>, run: &[u8]| {
        units.extend(run.iter().map(|&byte| if byte < 0x80 { u16::from(byte) } else { 0xFFFD }));
    };
    let mut units: Vec<u16> = Vec::with_capacity(bytes.len());
    let (mut in_base64, mut last) = (false, 0);
    let mut i = 0;
    while i < bytes.len() {
        let byte = bytes[i];
        if !in_base64 {
            if byte == shift {
                ascii(&mut units, &bytes[last..i]);
                last = i + 1;
                in_base64 = true;
            }
        } else if !is_base64(byte) {
            if i == last && byte == b'-' {
                units.push(u16::from(shift));
            } else {
                decode_utf7_base64(&mut units, &bytes[last..i]);
            }
            // A `-` ends the run without being written; another byte is read again, directly.
            if byte != b'-' {
                i -= 1;
            }
            last = i + 1;
            in_base64 = false;
        }
        i += 1;
    }
    let mut rest = Vec::new();
    if !in_base64 {
        ascii(&mut units, &bytes[last..]);
    } else {
        let run = &bytes[last..];
        let whole = run.len() - run.len() % 8;
        decode_utf7_base64(&mut units, &run[..whole]);
        decode_utf7_base64(&mut rest, &run[whole..]);
    }
    if units.first() == Some(&0xFEFF) {
        units.remove(0);
    }
    units.extend(rest);
    String::from_utf16_lossy(&units)
}

/// A base64 run of UTF-7 (only base64 characters, `,` for `/` in IMAP's), as Node's
/// `Buffer.from(run, "base64")` and then `iconv.decode(…, "utf16-be")` read it.
fn decode_utf7_base64(units: &mut Vec<u16>, run: &[u8]) {
    let sextet = |byte: u8| match byte {
        b'A'..=b'Z' => byte - b'A',
        b'a'..=b'z' => byte - b'a' + 26,
        b'0'..=b'9' => byte - b'0' + 52,
        b'+' => 62,
        _ => 63,
    };
    let (mut acc, mut bits) = (0u32, 0);
    let mut decoded = Vec::with_capacity(run.len() * 3 / 4);
    for &byte in run {
        acc = (acc << 6) | u32::from(sextet(byte));
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            decoded.push((acc >> bits) as u8);
        }
    }
    let start = units.len();
    units.extend(decoded.as_chunks::<2>().0.iter().map(|&pair| u16::from_be_bytes(pair)));
    if units.get(start) == Some(&0xFEFF) {
        units.remove(start);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels_resolve_as_in_browsers_then_as_in_iconv_lite() {
        let name = |label: &str| Charset::for_label(label).map(|charset| charset.name());
        assert_eq!(name(" UTF-8 "), Some("UTF-8"));
        assert_eq!(name("latin1"), Some("windows-1252"), "WHATWG first");
        assert_eq!(name("binary"), Some("windows-1252"));
        assert_eq!(name("ucs2"), Some("UTF-16LE"));
        assert_eq!(name("utf16le"), Some("UTF-16LE"));
        assert_eq!(name("CP437"), Some("cp437"));
        assert_eq!(name("IBM-850"), Some("cp850"));
        assert_eq!(name("UTF-32"), Some("utf32"));
        assert_eq!(name("windows-1252:1998"), Some("windows1252"), "iconv-lite's, without a WHATWG label");
        assert_eq!(name("Shift_JIS"), Some("Shift_JIS"));
        assert_eq!(name("utf-7"), Some("utf7"), "iconv-lite's, which browsers do not decode");
        assert_eq!(name("no-such-charset"), None);
    }

    #[test]
    fn single_byte_code_pages_decode_as_in_iconv_lite() {
        let cp437 = Charset::for_label("cp437").unwrap();
        assert_eq!(cp437.decode(b"caf\x82 \xC9\xCD\xBB"), "café ╔═╗");
        let mac = Charset::for_label("macintosh").unwrap();
        assert_eq!(mac.decode(b"\x8E"), "é");
    }

    #[test]
    fn utf32_detects_its_byte_order_and_drops_the_bom() {
        let le = Charset::for_label("utf-32le").unwrap();
        assert_eq!(le.decode(b"h\0\0\0i\0\0\0"), "hi");
        let auto = Charset::for_label("utf32").unwrap();
        assert_eq!(auto.decode(b"\0\0\xFE\xFF\0\0\0h\0\0\0i"), "hi", "big-endian by its BOM");
        assert_eq!(auto.decode(b"\0\0\0h\0\0\0i"), "hi", "big-endian by its characters");
        assert_eq!(auto.decode(b"h\0\0\0i\0"), "h\u{FFFD}", "an incomplete last character");
        assert_eq!(le.decode(b"\0\0\x11\0"), "\u{FFFD}", "beyond U+10FFFF");
    }

    #[test]
    fn utf7_decodes_as_in_iconv_lite() {
        let utf7 = Charset::for_label("UTF-7").unwrap();
        // Outputs of `iconv.decode(Buffer.from(input), "utf7")` with iconv-lite 0.7.3.
        assert_eq!(utf7.decode(b"Hi Mom -+Jjo--!"), "Hi Mom -\u{263A}-!");
        assert_eq!(utf7.decode(b"A+ImIDkQ."), "A\u{2262}\u{391}.", "a run ended by another byte");
        assert_eq!(utf7.decode(b"1 +- 1"), "1 + 1");
        assert_eq!(utf7.decode(b"+2D3eAA-"), "\u{1F600}", "a surrogate pair");
        assert_eq!(utf7.decode(b"+AGEAYgBjAGQ"), "abcd", "a run open at the end");
        assert_eq!(utf7.decode(b"+/v8AYQ-"), "a", "a byte order mark");
        assert_eq!(utf7.decode(b"caf\xE9"), "caf\u{FFFD}");
        let imap = Charset::for_label("utf-7-imap").unwrap();
        assert_eq!(imap.decode(b"&ZeVnLIqe-&-,"), "\u{65E5}\u{672C}\u{8A9E}&,");
        assert_eq!(imap.decode(b"&,,,-"), "\u{FFFF}", "`,` stands for `/`");
    }

    #[test]
    fn cesu8_pairs_surrogates() {
        let cesu8 = Charset::for_label("cesu-8").unwrap();
        // U+1F600 as two 3-byte surrogates, and NUL as C0 80.
        assert_eq!(cesu8.decode(b"a\xED\xA0\xBD\xED\xB8\x80\xC0\x80"), "a\u{1F600}\0");
        assert_eq!(cesu8.decode(b"\xF0\x9F\x98\x80"), "\u{FFFD}\u{FFFD}\u{FFFD}\u{FFFD}", "no 4-byte codes");
    }
}
