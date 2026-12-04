// Writes crates/crawlee-http/src/charset/tables.rs from the encodings of the iconv-lite that @crawlee/http uses:
//   node conformance/oracle/generate-charsets.cjs ../crawlee/packages/http-crawler > crates/crawlee-http/src/charset/tables.rs
// (needs a crawlee checkout with `pnpm install` done).
const from = process.argv[2];
const iconv = require(require.resolve('iconv-lite', { paths: [from] }));
const version = require(require.resolve('iconv-lite/package.json', { paths: [from] })).version;
iconv.getCodec('utf8'); // Loads the encodings.

const encodings = iconv.encodings;
const asciiHalf = Array.from({ length: 128 }, (_, i) => String.fromCharCode(i)).join('');

// What the codec each name resolves to is in Rust. `null`: not supported (UTF-7).
const byName = {
    // Node's own encodings; base64 and hex are not character encodings, and JS reads such pages as UTF-8.
    utf8: 'Whatwg("UTF-8")',
    base64: 'Whatwg("UTF-8")',
    hex: 'Whatwg("UTF-8")',
    ucs2: 'Whatwg("UTF-16LE")',
    // Node's `latin1`, which browsers and crawlee-rs read as windows-1252.
    binary: 'Whatwg("windows-1252")',
    cesu8: 'Cesu8',
    utf32le: 'Utf32Le',
    utf32be: 'Utf32Be',
    utf32: 'Utf32',
    utf16be: 'Whatwg("UTF-16BE")',
    utf16: 'Whatwg("UTF-16LE")',
    utf7: null,
    utf7imap: null,
    // The double-byte encodings, as the WHATWG ones they are.
    shiftjis: 'Whatwg("Shift_JIS")',
    eucjp: 'Whatwg("EUC-JP")',
    cp936: 'Whatwg("GBK")',
    gbk: 'Whatwg("GBK")',
    gb18030: 'Whatwg("gb18030")',
    cp949: 'Whatwg("EUC-KR")',
    cp950: 'Whatwg("Big5")',
    big5hkscs: 'Whatwg("Big5")',
};

// Labels Node knows (`Buffer.isEncoding`) that iconv-lite does not.
const nodeOnly = { base64url: 'Whatwg("UTF-8")' };

const tables = [];
const tableIndex = new Map();
const rows = [];
for (const label of [...Object.keys(encodings), ...Object.keys(nodeOnly)].sort()) {
    if (label.startsWith('_')) continue;
    if (label in nodeOnly) {
        rows.push(`    (${JSON.stringify(label)}, Codec::${nodeOnly[label]}),`);
        continue;
    }
    let name = label;
    while (typeof encodings[name] === 'string') name = encodings[name];
    const def = encodings[name];
    let codec;
    if (def && typeof def === 'object' && def.type === '_sbcs') {
        if (!tableIndex.has(name)) {
            const chars = def.chars.length === 128 ? asciiHalf + def.chars : def.chars;
            if (chars.length !== 256) throw new Error(`${name}: ${chars.length} characters`);
            tableIndex.set(name, tables.length);
            tables.push({ name, chars });
        }
        codec = `SingleByte(${tableIndex.get(name)})`;
    } else if (name in byName) {
        codec = byName[name];
    } else {
        throw new Error(`No mapping for ${label} (${name})`);
    }
    if (codec !== null) rows.push(`    (${JSON.stringify(label)}, Codec::${codec}),`);
}

const escape = (chars) =>
    Array.from(chars, (c) => {
        const code = c.charCodeAt(0);
        if (c === '"' || c === '\\') return `\\${c}`;
        return code >= 0x20 && code < 0x7f ? c : `\\u{${code.toString(16)}}`;
    }).join('');

console.log(`//! The encodings of \`iconv-lite\` ${version}, which Crawlee for JS decodes responses with when Node does not
//! know a charset, for the labels the WHATWG Encoding Standard does not know.
//!
//! Generated from \`iconv.encodings\`: each label, normalized as iconv-lite does, with what it resolves to.
//! Regenerate with \`conformance/oracle/generate-charsets.cjs\`.

use super::Codec;

/// \`(label, codec)\`, sorted by label.
pub(super) static LABELS: &[(&str, Codec)] = &[
${rows.join('\n')}
];

/// The 256 characters of each single-byte encoding, by byte (U+FFFD for the bytes it leaves undefined).
pub(super) static SINGLE_BYTE: &[(&str, &str)] = &[
${tables.map(({ name, chars }) => `    (${JSON.stringify(name)}, "${escape(chars)}"),`).join('\n')}
];`);
