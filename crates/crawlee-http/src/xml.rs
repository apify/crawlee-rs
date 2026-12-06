//! XML documents as htmlparser2's `xmlMode` builds them: its tokenizer, ported, and its tree
//! rules.
//!
//! Names are kept as written (`dc:creator`, `xml:lang`, `xmlns:dc`), in no namespace, and
//! attributes in source order; the first of duplicate attributes wins. Entities are decoded
//! strictly: the five of XML and numeric ones, each with its `;`. A closing tag closes the
//! nearest open element of its name (and everything opened after it), and one with no open
//! element of its name is ignored. CDATA sections are text.

use ego_tree::NodeId;
use scraper::node::{Comment, Doctype, Element, ProcessingInstruction, Text};
use scraper::{Html, Node};
use xml5ever::{Attribute, LocalName, QualName, ns};

/// Parses `xml` into a tree of `scraper` nodes.
pub(crate) fn parse(xml: &str) -> Html {
    let mut tokenizer = Tokenizer::new(xml);
    tokenizer.run();
    tokenizer.builder.html
}

/// The tokenizer states of htmlparser2 that `xmlMode` reaches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Text,
    BeforeTagName,
    InTagName,
    InSelfClosingTag,
    BeforeClosingTagName,
    InClosingTagName,
    AfterClosingTagName,
    BeforeAttributeName,
    InAttributeName,
    AfterAttributeName,
    BeforeAttributeValue,
    InAttributeValueDq,
    InAttributeValueSq,
    InAttributeValueNq,
    BeforeDeclaration,
    InDeclaration,
    InProcessingInstruction,
    BeforeComment,
    CdataSequence,
    InSpecialComment,
    InCommentLike,
}

const CDATA: &[u8] = b"CDATA[";
const CDATA_END: &[u8] = b"]]>";
const COMMENT_END: &[u8] = b"-->";

fn is_whitespace(c: u8) -> bool {
    matches!(c, b' ' | b'\n' | b'\t' | b'\x0C' | b'\r')
}

fn is_end_of_tag_section(c: u8) -> bool {
    c == b'/' || c == b'>' || is_whitespace(c)
}

/// In `xmlMode`, anything that does not end the tag starts a name.
fn is_tag_start_char(c: u8) -> bool {
    !is_end_of_tag_section(c)
}

/// htmlparser2's `Tokenizer`, over the whole input at once. Indices are byte offsets; every
/// one that delimits a section is at an ASCII character or the end, so slices stay on character
/// boundaries.
struct Tokenizer<'a> {
    input: &'a str,
    bytes: &'a [u8],
    state: State,
    /// The start of the section being read; `None` where htmlparser2 has -1.
    section_start: Option<usize>,
    index: usize,
    sequence: &'static [u8],
    sequence_index: usize,
    builder: Builder,
}

impl<'a> Tokenizer<'a> {
    fn new(input: &'a str) -> Self {
        Tokenizer {
            input,
            bytes: input.as_bytes(),
            state: State::Text,
            section_start: Some(0),
            index: 0,
            sequence: COMMENT_END,
            sequence_index: 0,
            builder: Builder::new(),
        }
    }

    fn slice(&self, start: usize, end: usize) -> &'a str {
        let input = self.input;
        if start >= end { "" } else { &input[start..end] }
    }

    fn start(&self) -> usize {
        self.section_start.unwrap_or(0)
    }

    fn run(&mut self) {
        while self.index < self.bytes.len() {
            let c = self.bytes[self.index];
            match self.state {
                State::Text => self.state_text(c),
                State::BeforeTagName => self.state_before_tag_name(c),
                State::InTagName => self.state_in_tag_name(c),
                State::InSelfClosingTag => self.state_in_self_closing_tag(c),
                State::BeforeClosingTagName => self.state_before_closing_tag_name(c),
                State::InClosingTagName => self.state_in_closing_tag_name(c),
                State::AfterClosingTagName => self.state_after_closing_tag_name(c),
                State::BeforeAttributeName => self.state_before_attribute_name(c),
                State::InAttributeName => self.state_in_attribute_name(c),
                State::AfterAttributeName => self.state_after_attribute_name(c),
                State::BeforeAttributeValue => self.state_before_attribute_value(c),
                State::InAttributeValueDq => self.state_in_attribute_value_quoted(c, b'"'),
                State::InAttributeValueSq => self.state_in_attribute_value_quoted(c, b'\''),
                State::InAttributeValueNq => self.state_in_attribute_value_unquoted(c),
                State::BeforeDeclaration => self.state_before_declaration(c),
                State::InDeclaration => self.state_in_declaration(c),
                State::InProcessingInstruction => self.state_in_processing_instruction(c),
                State::BeforeComment => self.state_before_comment(c),
                State::CdataSequence => self.state_cdata_sequence(c),
                State::InSpecialComment => self.state_in_special_comment(c),
                State::InCommentLike => self.state_in_comment_like(c),
            }
            self.index += 1;
        }
        self.handle_trailing_data();
    }

    /// Moves to the next `c`, returning whether there is one; else to the last character.
    fn fast_forward_to(&mut self, c: u8) -> bool {
        match self.bytes[self.index + 1..].iter().position(|&b| b == c) {
            Some(offset) => {
                self.index += 1 + offset;
                true
            }
            None => {
                self.index = self.bytes.len() - 1;
                false
            }
        }
    }

    fn state_text(&mut self, c: u8) {
        if c == b'<' {
            if self.index > self.start() {
                self.builder.text(self.slice(self.start(), self.index));
            }
            self.state = State::BeforeTagName;
            self.section_start = Some(self.index);
        } else if c == b'&' {
            self.entity(true);
        }
    }

    /// Decodes the entity at `index`, if it is one: the text, or attribute value, before it is
    /// emitted, then the character, and reading goes on after it.
    fn entity(&mut self, in_text: bool) {
        let Some((decoded, consumed)) = decode_entity(&self.bytes[self.index..]) else {
            return;
        };
        let start = self.start();
        if start < self.index {
            let before = self.slice(start, self.index);
            if in_text {
                self.builder.text(before);
            } else {
                self.builder.attribute_value.push_str(before);
            }
        }
        if in_text {
            self.builder.text(decoded.encode_utf8(&mut [0; 4]));
        } else {
            self.builder.attribute_value.push(decoded);
        }
        self.section_start = Some(self.index + consumed);
        self.index += consumed - 1;
    }

    fn state_cdata_sequence(&mut self, c: u8) {
        if c == CDATA[self.sequence_index] {
            self.sequence_index += 1;
            if self.sequence_index == CDATA.len() {
                self.state = State::InCommentLike;
                self.sequence = CDATA_END;
                self.sequence_index = 0;
                self.section_start = Some(self.index + 1);
            }
        } else {
            self.sequence_index = 0;
            self.state = State::InDeclaration;
            self.state_in_declaration(c);
        }
    }

    /// Comments and CDATA sections, which end with `-->` and `]]>`.
    fn state_in_comment_like(&mut self, c: u8) {
        if c == self.sequence[self.sequence_index] {
            self.sequence_index += 1;
            if self.sequence_index == self.sequence.len() {
                let (start, end) = (self.start(), (self.index + 1).saturating_sub(self.sequence.len()));
                if self.sequence == CDATA_END {
                    self.builder.text(self.slice(start, end));
                } else {
                    self.builder.comment(self.slice(start, end));
                }
                self.sequence_index = 0;
                self.section_start = Some(self.index + 1);
                self.state = State::Text;
            }
        } else if self.sequence_index == 0 {
            if self.fast_forward_to(self.sequence[0]) {
                self.sequence_index = 1;
            }
        } else if c != self.sequence[self.sequence_index - 1] {
            self.sequence_index = 0;
        }
    }

    fn state_before_tag_name(&mut self, c: u8) {
        if c == b'!' {
            self.state = State::BeforeDeclaration;
            self.section_start = Some(self.index + 1);
        } else if c == b'?' {
            self.state = State::InProcessingInstruction;
            self.section_start = Some(self.index + 1);
        } else if is_tag_start_char(c) {
            self.section_start = Some(self.index);
            self.state = State::InTagName;
        } else if c == b'/' {
            self.state = State::BeforeClosingTagName;
        } else {
            self.state = State::Text;
            self.state_text(c);
        }
    }

    fn state_in_tag_name(&mut self, c: u8) {
        if is_end_of_tag_section(c) {
            self.builder.open_tag_name(self.slice(self.start(), self.index));
            self.section_start = None;
            self.state = State::BeforeAttributeName;
            self.state_before_attribute_name(c);
        }
    }

    fn state_before_closing_tag_name(&mut self, c: u8) {
        if is_whitespace(c) {
            // Ignored.
        } else if c == b'>' {
            self.state = State::Text;
        } else {
            self.state = if is_tag_start_char(c) { State::InClosingTagName } else { State::InSpecialComment };
            self.section_start = Some(self.index);
        }
    }

    fn state_in_closing_tag_name(&mut self, c: u8) {
        if c == b'>' || is_whitespace(c) {
            self.builder.close_tag(self.slice(self.start(), self.index));
            self.section_start = None;
            self.state = State::AfterClosingTagName;
            self.state_after_closing_tag_name(c);
        }
    }

    fn state_after_closing_tag_name(&mut self, c: u8) {
        if c == b'>' || self.fast_forward_to(b'>') {
            self.state = State::Text;
            self.section_start = Some(self.index + 1);
        }
    }

    fn state_before_attribute_name(&mut self, c: u8) {
        if c == b'>' {
            self.builder.open_tag_end();
            self.state = State::Text;
            self.section_start = Some(self.index + 1);
        } else if c == b'/' {
            self.state = State::InSelfClosingTag;
        } else if !is_whitespace(c) {
            self.state = State::InAttributeName;
            self.section_start = Some(self.index);
        }
    }

    fn state_in_self_closing_tag(&mut self, c: u8) {
        if c == b'>' {
            self.builder.self_closing_tag();
            self.state = State::Text;
            self.section_start = Some(self.index + 1);
        } else if !is_whitespace(c) {
            self.state = State::BeforeAttributeName;
            self.state_before_attribute_name(c);
        }
    }

    fn state_in_attribute_name(&mut self, c: u8) {
        if c == b'=' || is_end_of_tag_section(c) {
            self.builder.attribute_name = self.slice(self.start(), self.index).to_owned();
            self.section_start = Some(self.index);
            self.state = State::AfterAttributeName;
            self.state_after_attribute_name(c);
        }
    }

    fn state_after_attribute_name(&mut self, c: u8) {
        if c == b'=' {
            self.state = State::BeforeAttributeValue;
        } else if c == b'/' || c == b'>' {
            self.builder.attribute_end();
            self.section_start = None;
            self.state = State::BeforeAttributeName;
            self.state_before_attribute_name(c);
        } else if !is_whitespace(c) {
            self.builder.attribute_end();
            self.state = State::InAttributeName;
            self.section_start = Some(self.index);
        }
    }

    fn state_before_attribute_value(&mut self, c: u8) {
        if c == b'"' {
            self.state = State::InAttributeValueDq;
            self.section_start = Some(self.index + 1);
        } else if c == b'\'' {
            self.state = State::InAttributeValueSq;
            self.section_start = Some(self.index + 1);
        } else if !is_whitespace(c) {
            self.section_start = Some(self.index);
            self.state = State::InAttributeValueNq;
            self.state_in_attribute_value_unquoted(c);
        }
    }

    fn state_in_attribute_value_quoted(&mut self, c: u8, quote: u8) {
        if c == quote {
            let data = self.slice(self.start(), self.index);
            self.builder.attribute_value.push_str(data);
            self.section_start = None;
            self.builder.attribute_end();
            self.state = State::BeforeAttributeName;
        } else if c == b'&' {
            self.entity(false);
        }
    }

    fn state_in_attribute_value_unquoted(&mut self, c: u8) {
        if is_whitespace(c) || c == b'>' {
            let data = self.slice(self.start(), self.index);
            self.builder.attribute_value.push_str(data);
            self.section_start = None;
            self.builder.attribute_end();
            self.state = State::BeforeAttributeName;
            self.state_before_attribute_name(c);
        } else if c == b'&' {
            self.entity(false);
        }
    }

    fn state_before_declaration(&mut self, c: u8) {
        if c == b'[' {
            self.state = State::CdataSequence;
            self.sequence_index = 0;
        } else {
            self.state = if c == b'-' { State::BeforeComment } else { State::InDeclaration };
        }
    }

    fn state_in_declaration(&mut self, c: u8) {
        if c == b'>' || self.fast_forward_to(b'>') {
            self.builder.declaration(self.slice(self.start(), self.index));
            self.state = State::Text;
            self.section_start = Some(self.index + 1);
        }
    }

    fn state_in_processing_instruction(&mut self, c: u8) {
        if c == b'>' || self.fast_forward_to(b'>') {
            self.builder.processing_instruction(self.slice(self.start(), self.index));
            self.state = State::Text;
            self.section_start = Some(self.index + 1);
        }
    }

    fn state_before_comment(&mut self, c: u8) {
        if c == b'-' {
            self.state = State::InCommentLike;
            self.sequence = COMMENT_END;
            // `<!-->` is an empty comment.
            self.sequence_index = 2;
            self.section_start = Some(self.index + 1);
        } else {
            self.state = State::InDeclaration;
        }
    }

    /// `</` and something that cannot start a name, up to `>`: a comment.
    fn state_in_special_comment(&mut self, c: u8) {
        if c == b'>' || self.fast_forward_to(b'>') {
            self.builder.comment(self.slice(self.start(), self.index));
            self.state = State::Text;
            self.section_start = Some(self.index + 1);
        }
    }

    /// What is left at the end: an unfinished comment or CDATA section is one, an unfinished tag
    /// is dropped, and anything else is text.
    fn handle_trailing_data(&mut self) {
        let end = self.bytes.len();
        let Some(start) = self.section_start.filter(|start| *start < end) else {
            return;
        };
        match self.state {
            State::InCommentLike if self.sequence == CDATA_END => self.builder.text(self.slice(start, end)),
            State::InCommentLike => self.builder.comment(self.slice(start, end)),
            State::InTagName
            | State::BeforeAttributeName
            | State::BeforeAttributeValue
            | State::AfterAttributeName
            | State::InAttributeName
            | State::InAttributeValueSq
            | State::InAttributeValueDq
            | State::InAttributeValueNq
            | State::InClosingTagName => {}
            _ => self.builder.text(self.slice(start, end)),
        }
    }
}

/// The entity at the start of `input` (which starts with `&`), decoded as `entities` does in
/// strict XML mode, and its length; `None` when it is not one, and `&` is text.
fn decode_entity(input: &[u8]) -> Option<(char, usize)> {
    for (name, decoded) in [("amp;", '&'), ("lt;", '<'), ("gt;", '>'), ("quot;", '"'), ("apos;", '\'')] {
        if input[1..].starts_with(name.as_bytes()) {
            return Some((decoded, 1 + name.len()));
        }
    }
    if input.get(1) != Some(&b'#') {
        return None;
    }
    let hex = matches!(input.get(2), Some(b'x' | b'X'));
    let digits_start = if hex { 3 } else { 2 };
    let radix = if hex { 16 } else { 10 };
    let digits = input[digits_start.min(input.len())..].iter().take_while(|c| (**c as char).is_digit(radix)).count();
    let end = digits_start + digits;
    if digits == 0 || input.get(end) != Some(&b';') {
        return None;
    }
    let code_point = input[digits_start..end].iter().fold(0u64, |value, c| {
        value.saturating_mul(radix as u64).saturating_add((*c as char).to_digit(radix).unwrap_or(0) as u64)
    });
    Some((replace_code_point(code_point), end + 1))
}

/// `replaceCodePoint` of `entities`: NUL, surrogates and values past Unicode become U+FFFD, and
/// C1 controls the Windows-1252 characters they stand for.
fn replace_code_point(code_point: u64) -> char {
    const C1: [(u64, char); 27] = [
        (0x80, '\u{20AC}'),
        (0x82, '\u{201A}'),
        (0x83, '\u{0192}'),
        (0x84, '\u{201E}'),
        (0x85, '\u{2026}'),
        (0x86, '\u{2020}'),
        (0x87, '\u{2021}'),
        (0x88, '\u{02C6}'),
        (0x89, '\u{2030}'),
        (0x8A, '\u{0160}'),
        (0x8B, '\u{2039}'),
        (0x8C, '\u{0152}'),
        (0x8E, '\u{017D}'),
        (0x91, '\u{2018}'),
        (0x92, '\u{2019}'),
        (0x93, '\u{201C}'),
        (0x94, '\u{201D}'),
        (0x95, '\u{2022}'),
        (0x96, '\u{2013}'),
        (0x97, '\u{2014}'),
        (0x98, '\u{02DC}'),
        (0x99, '\u{2122}'),
        (0x9A, '\u{0161}'),
        (0x9B, '\u{203A}'),
        (0x9C, '\u{0153}'),
        (0x9E, '\u{017E}'),
        (0x9F, '\u{0178}'),
    ];
    if let Some((_, replacement)) = C1.iter().find(|(c1, _)| *c1 == code_point) {
        return *replacement;
    }
    u32::try_from(code_point).ok().filter(|c| *c != 0).and_then(char::from_u32).unwrap_or('\u{FFFD}')
}

/// The name of a declaration or processing instruction: up to whitespace or `/`
/// (`getInstructionName`).
fn instruction_name(value: &str) -> &str {
    value.find(|c: char| c.is_whitespace() || c == '/').map_or(value, |end| &value[..end])
}

/// A name as written, in no namespace.
fn written_name(name: &str) -> QualName {
    QualName::new(None, ns!(), LocalName::from(name))
}

/// htmlparser2's `Parser` in `xmlMode` with domhandler, building `scraper` nodes.
struct Builder {
    html: Html,
    /// The open elements, innermost last, with their names.
    open: Vec<(NodeId, String)>,
    /// The tag being read and its attributes.
    tag_name: String,
    attributes: Vec<Attribute>,
    attribute_name: String,
    attribute_value: String,
}

impl Builder {
    fn new() -> Self {
        Builder {
            html: Html::new_document(),
            open: Vec::new(),
            tag_name: String::new(),
            attributes: Vec::new(),
            attribute_name: String::new(),
            attribute_value: String::new(),
        }
    }

    fn append(&mut self, node: Node) -> NodeId {
        let parent = self.open.last().map(|(id, _)| *id).unwrap_or_else(|| self.html.tree.root().id());
        let mut parent = self.html.tree.get_mut(parent).expect("open elements are in the tree");
        parent.append(node).id()
    }

    /// Text, joined to the text node before it, as domhandler does.
    fn text(&mut self, text: &str) {
        if text.is_empty() {
            return;
        }
        let parent = self.open.last().map(|(id, _)| *id).unwrap_or_else(|| self.html.tree.root().id());
        let mut parent = self.html.tree.get_mut(parent).expect("open elements are in the tree");
        if let Some(mut last) = parent.last_child()
            && let Node::Text(existing) = last.value()
        {
            existing.text.push_slice(text);
            return;
        }
        self.append(Node::Text(Text { text: text.into() }));
    }

    fn comment(&mut self, comment: &str) {
        self.append(Node::Comment(Comment { comment: comment.into() }));
    }

    fn open_tag_name(&mut self, name: &str) {
        self.tag_name = name.to_owned();
        self.attributes.clear();
    }

    /// The first of duplicate attributes wins.
    fn attribute_end(&mut self) {
        let name = written_name(&std::mem::take(&mut self.attribute_name));
        let value = std::mem::take(&mut self.attribute_value);
        if !self.attributes.iter().any(|existing| existing.name == name) {
            self.attributes.push(Attribute { name, value: value.into() });
        }
    }

    fn element(&mut self) -> (NodeId, String) {
        let name = std::mem::take(&mut self.tag_name);
        let attributes = std::mem::take(&mut self.attributes);
        (self.append(Node::Element(Element::new(written_name(&name), attributes))), name)
    }

    fn open_tag_end(&mut self) {
        let opened = self.element();
        self.open.push(opened);
    }

    fn self_closing_tag(&mut self) {
        self.element();
    }

    fn close_tag(&mut self, name: &str) {
        if let Some(position) = self.open.iter().rposition(|(_, open)| open == name) {
            self.open.truncate(position);
        }
    }

    /// `<!DOCTYPE …>` is the document type; the other declarations have no node here.
    fn declaration(&mut self, value: &str) {
        if !instruction_name(value).eq_ignore_ascii_case("doctype") {
            return;
        }
        let mut parts = value["doctype".len()..].split_whitespace();
        let name = parts.next().unwrap_or_default();
        let unquote = |part: Option<&str>| part.unwrap_or_default().trim_matches(['"', '\'']).to_owned();
        let (public_id, system_id) = match parts.next() {
            Some(keyword) if keyword.eq_ignore_ascii_case("public") => {
                let public_id = unquote(parts.next());
                (public_id, unquote(parts.next()))
            }
            Some(keyword) if keyword.eq_ignore_ascii_case("system") => (String::new(), unquote(parts.next())),
            _ => (String::new(), String::new()),
        };
        self.append(Node::Doctype(Doctype {
            name: name.into(),
            public_id: public_id.as_str().into(),
            system_id: system_id.as_str().into(),
        }));
    }

    /// `<?target data?>`, the data with its closing `?`, as htmlparser2 keeps it.
    fn processing_instruction(&mut self, value: &str) {
        let target = instruction_name(value);
        let data = value[target.len()..].trim_start();
        self.append(Node::ProcessingInstruction(ProcessingInstruction { target: target.into(), data: data.into() }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn serialize(xml: &str) -> String {
        parse(xml).root_element().html()
    }

    #[test]
    fn names_and_attributes_are_kept_as_written() {
        assert_eq!(
            serialize(
                r#"<rss v="2" xmlns:dc="u" xmlns="d"><dc:creator xml:lang="en" b="1" a="2">Ann</dc:creator></rss>"#
            ),
            r#"<rss v="2" xmlns:dc="u" xmlns="d"><dc:creator xml:lang="en" b="1" a="2">Ann</dc:creator></rss>"#,
        );
    }

    #[test]
    fn closing_tags_close_the_nearest_open_element_of_their_name() {
        assert_eq!(serialize("<a><b><c>x</b>y</d></a>"), "<a><b><c>x</c></b>y</a>");
        assert_eq!(serialize(r#"<a x="1" x="2"><e/>t<![CDATA[<c>]]></a>"#), r#"<a x="1"><e></e>t&lt;c&gt;</a>"#);
    }

    #[test]
    fn entities_are_decoded_strictly() {
        let text = |xml: &str| parse(xml).root_element().text().collect::<String>();
        assert_eq!(text("<a>&lt;&amp;&#65;&#x42;&#128;&#0;</a>"), "<&AB\u{20AC}\u{FFFD}");
        // Without `;`, or not one of XML's, an entity is text.
        assert_eq!(text("<a>&amp &nbsp; &#65 &bogus;</a>"), "&amp &nbsp; &#65 &bogus;");
        let attribute = parse(r#"<a href="?a=1&amp;b=2&c" t='x&quot;y'/>"#);
        let element = attribute.root_element();
        assert_eq!(element.attr("href"), Some("?a=1&b=2&c"));
        assert_eq!(element.attr("t"), Some("x\"y"));
    }

    #[test]
    fn declarations_instructions_and_comments() {
        let html = parse("<?xml version=\"1.0\"?><!DOCTYPE note SYSTEM \"n.dtd\"><!--c--><!----><note a b=c/>");
        let nodes: Vec<String> = html
            .tree
            .root()
            .children()
            .map(|node| match node.value() {
                Node::ProcessingInstruction(pi) => format!("pi {} {}", &*pi.target, &*pi.data),
                Node::Doctype(doctype) => format!("doctype {} {}", doctype.name(), doctype.system_id()),
                Node::Comment(comment) => format!("comment {}", &**comment),
                Node::Element(element) => {
                    let attrs: Vec<String> = element.attrs().map(|(name, value)| format!("{name}={value}")).collect();
                    format!("element {} {}", element.name(), attrs.join(","))
                }
                other => format!("{other:?}"),
            })
            .collect();
        assert_eq!(
            nodes,
            ["pi xml version=\"1.0\"?", "doctype note n.dtd", "comment c", "comment ", "element note a=,b=c/"]
        );
    }

    #[test]
    fn unfinished_input_ends_as_htmlparser2_ends_it() {
        assert_eq!(serialize("<a>x < y <b"), "<a>x &lt; y </a>");
        assert_eq!(serialize("<a>x</>y</a>"), "<a>x&lt;/&gt;y</a>");
        assert_eq!(serialize("<a><!-- open"), "<a><!-- open--></a>");
    }
}
