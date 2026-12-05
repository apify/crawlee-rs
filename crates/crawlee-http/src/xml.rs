//! XML documents as htmlparser2's `xmlMode` builds them, on xml5ever's tokenizer.
//!
//! xml5ever's own tree builder resolves namespaces: it drops `xmlns` declarations and names
//! `<dc:creator>` after its namespace. htmlparser2 does neither: names are kept as written
//! (`dc:creator`, `xml:lang`), the first of duplicate attributes wins, a closing tag closes the
//! nearest open element of its name (and everything opened after it), and one with no open
//! element of its name is ignored.

use std::cell::RefCell;

use ego_tree::NodeId;
use scraper::node::{Comment, Doctype, Element, ProcessingInstruction, Text};
use scraper::{Html, Node};
use xml5ever::buffer_queue::BufferQueue;
use xml5ever::tendril::StrTendril;
use xml5ever::tokenizer::{ProcessResult, TagKind, Token, TokenSink, XmlTokenizer};
use xml5ever::{Attribute, LocalName, QualName, ns};

/// Parses `xml` into a tree of `scraper` nodes.
pub(crate) fn parse(xml: &str) -> Html {
    let builder = Builder { html: RefCell::new(Html::new_document()), open: RefCell::new(Vec::new()) };
    let tokenizer = XmlTokenizer::new(builder, Default::default());
    let input = BufferQueue::default();
    input.push_back(StrTendril::from_slice(xml));
    let _ = tokenizer.feed(&input);
    tokenizer.end();
    tokenizer.sink.html.into_inner()
}

/// `name` as written: `prefix:local`, in no namespace.
fn written_name(name: &QualName) -> QualName {
    let local = match &name.prefix {
        Some(prefix) => LocalName::from(format!("{prefix}:{}", name.local)),
        None => name.local.clone(),
    };
    QualName::new(None, ns!(), local)
}

struct Builder {
    html: RefCell<Html>,
    /// The open elements, innermost last, with their names.
    open: RefCell<Vec<(NodeId, LocalName)>>,
}

impl Builder {
    fn append(&self, node: Node) -> NodeId {
        let mut html = self.html.borrow_mut();
        let parent = self.open.borrow().last().map(|(id, _)| *id).unwrap_or_else(|| html.tree.root().id());
        let mut parent = html.tree.get_mut(parent).expect("open elements are in the tree");
        parent.append(node).id()
    }

    fn append_text(&self, text: &str) {
        {
            let mut html = self.html.borrow_mut();
            let parent = self.open.borrow().last().map(|(id, _)| *id).unwrap_or_else(|| html.tree.root().id());
            let mut parent = html.tree.get_mut(parent).expect("open elements are in the tree");
            if let Some(mut last) = parent.last_child()
                && let Node::Text(existing) = last.value()
            {
                existing.text.push_slice(text);
                return;
            }
        }
        self.append(Node::Text(Text { text: text.into() }));
    }
}

impl TokenSink for Builder {
    type Handle = ();

    fn process_token(&self, token: Token) -> ProcessResult<()> {
        match token {
            Token::Tag(tag) => match tag.kind {
                TagKind::StartTag | TagKind::EmptyTag => {
                    let name = written_name(&tag.name);
                    let mut attrs: Vec<Attribute> = Vec::with_capacity(tag.attrs.len());
                    for attr in tag.attrs {
                        let name = written_name(&attr.name);
                        if !attrs.iter().any(|existing| existing.name == name) {
                            attrs.push(Attribute { name, value: attr.value });
                        }
                    }
                    let local = name.local.clone();
                    let id = self.append(Node::Element(Element::new(name, attrs)));
                    if tag.kind == TagKind::StartTag {
                        self.open.borrow_mut().push((id, local));
                    }
                }
                TagKind::EndTag => {
                    let name = written_name(&tag.name).local;
                    let mut open = self.open.borrow_mut();
                    if let Some(position) = open.iter().rposition(|(_, open)| *open == name) {
                        open.truncate(position);
                    }
                }
                TagKind::ShortTag => {
                    self.open.borrow_mut().pop();
                }
            },
            Token::Characters(text) => self.append_text(&text),
            Token::NullCharacter => self.append_text("\u{FFFD}"),
            Token::Comment(comment) => {
                self.append(Node::Comment(Comment { comment: (*comment).into() }));
            }
            Token::ProcessingInstruction(pi) => {
                self.append(Node::ProcessingInstruction(ProcessingInstruction {
                    target: (*pi.target).into(),
                    data: (*pi.data).into(),
                }));
            }
            Token::Doctype(doctype) => {
                self.append(Node::Doctype(Doctype {
                    name: doctype.name.as_deref().unwrap_or_default().into(),
                    public_id: doctype.public_id.as_deref().unwrap_or_default().into(),
                    system_id: doctype.system_id.as_deref().unwrap_or_default().into(),
                }));
            }
            Token::EndOfFile | Token::ParseError(_) => {}
        }
        ProcessResult::Continue
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn serialize(xml: &str) -> String {
        parse(xml).root_element().html()
    }

    #[test]
    fn names_are_kept_as_written() {
        assert_eq!(
            serialize(r#"<rss v="2" xmlns:dc="u"><dc:creator xml:lang="en" b="1" a="2">Ann</dc:creator></rss>"#),
            r#"<rss xmlns:dc="u" v="2"><dc:creator xml:lang="en" b="1" a="2">Ann</dc:creator></rss>"#,
            "xml5ever's tokenizer moves namespace declarations first"
        );
    }

    #[test]
    fn closing_tags_close_the_nearest_open_element_of_their_name() {
        assert_eq!(serialize("<a><b><c>x</b>y</d></a>"), "<a><b><c>x</c></b>y</a>");
        assert_eq!(serialize(r#"<a x="1" x="2"><e/>t<![CDATA[<c>]]></a>"#), r#"<a x="1"><e></e>t&lt;c&gt;</a>"#);
    }
}
