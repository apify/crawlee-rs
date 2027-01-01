//! Emails, phone numbers and social profile links in text, as `social` of `@crawlee/utils` finds
//! them. [`parse_handles_from_html`] of `crawlee-http` combines them for a whole page.
//!
//! The regular expressions are those of Crawlee for JS, compiled with `fancy_regex`, and keep
//! their JavaScript meaning (see [`crate::js::translate_regex`]). The JavaScript names of the
//! `*_REGEX` (anchored) and `*_REGEX_GLOBAL` (to search with) constants are kept.
//!
//! [`parse_handles_from_html`]: https://docs.rs/crawlee-http/latest/crawlee_http/extract/fn.parse_handles_from_html.html

use std::sync::LazyLock;

use fancy_regex::Regex;

use crate::js;

// Inspired by https://zapier.com/blog/extract-links-email-phone-regex/. The dot-atom local part
// and the domain labels have the length bounds of RFC 5321, against quadratic backtracking.
const EMAIL_REGEX_STRING: &str = r#"(?:[a-z0-9!#$%&'*+/=?^_`{|}~-]{1,64}(?:\.[a-z0-9!#$%&'*+/=?^_`{|}~-]{1,64}){0,32}|"(?:[\x01-\x08\x0b\x0c\x0e-\x1f\x21\x23-\x5b\x5d-\x7f]|\\[\x01-\x09\x0b\x0c\x0e-\x7f])*")@(?:(?:[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?\.)+[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?|\[(?:(?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\.){3}(?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?|[a-z0-9-]*[a-z0-9]:(?:[\x01-\x08\x0b\x0c\x0e-\x1f\x21-\x5a\x53-\x7f]|\\[\x01-\x09\x0b\x0c\x0e-\x7f])+)\])"#;

/// A whole string that is an email address.
pub static EMAIL_REGEX: LazyLock<Regex> = LazyLock::new(|| anchored(EMAIL_REGEX_STRING));
/// Email addresses within a text.
pub static EMAIL_REGEX_GLOBAL: LazyLock<Regex> = LazyLock::new(|| js::regex(EMAIL_REGEX_STRING, true));

static EMAIL_URL_PREFIX_REGEX: LazyLock<Regex> = LazyLock::new(|| js::regex("^mailto:", true));

/// `tel:`, `tel:/` and `tel://`, and the same with `phone`, `telephone` and `callto`.
static PHONE_URL_PREFIX_REGEX: LazyLock<Regex> =
    LazyLock::new(|| js::regex(r"^(tel|phone|telephone|callto):(\/)?(\/)?", true));

/// Typical phone number patterns, longer before shorter: they are tried in this order.
const PHONE_REGEXS_STRINGS: [&str; 13] = [
    // 775123456
    "[0-9]{6,15}",
    // (51) 5667-9987 or (19)94138-9398
    r"\([0-9]{2}\)( )?[0-9]{4,5}-[0-9]{4}(?![0-9])",
    // 1(262) 955-95-79 or 1(262)955.95.79
    r"([0-9]{1,4}( )?)?\([0-9]{2,4}\)( )?[0-9]{2,4}[-.][0-9]{2}[-.][0-9]{2}",
    // 1(413)555-2378 or 1(413)555.2378 or 1 (413) 555-2378 or 1 (413) 555 2378 or (303) 494-2320
    r"([0-9]{1,4}( )?)?\([0-9]{2,4}\)( )?[0-9]{2,4}(( )?(-|.))?( )?[0-9]{2,6}",
    // 413-577-1234-564
    "[0-9]{2,4}-[0-9]{2,4}-[0-9]{2,4}-[0-9]{2,6}",
    // 413-577-1234
    "[0-9]{2,4}-[0-9]{2,4}-[0-9]{2,6}",
    // 413-577
    "[0-9]{2,4}-[0-9]{2,6}",
    // 413.577.1234.564
    r"[0-9]{2,4}\.[0-9]{2,4}\.[0-9]{2,4}\.[0-9]{2,6}",
    // 413.577.1234
    r"[0-9]{2,4}\.[0-9]{2,4}\.[0-9]{2,6}",
    // 413.577
    r"[0-9]{2,4}\.[0-9]{2,6}",
    // 413 577 1234 564
    "[0-9]{2,4} [0-9]{2,4} [0-9]{2,4} [0-9]{2,6}",
    // 413 577 1234
    "[0-9]{2,4} [0-9]{2,4} [0-9]{2,6}",
    // 123 4567
    "[0-9]{2,4} [0-9]{3,8}",
];

/// The fewest digits a phone number has: the patterns alone match many things that are not.
const PHONE_MIN_DIGITS: usize = 7;

/// Every phone pattern, each optionally prefixed with `+` or `00`.
fn phone_alternatives() -> String {
    PHONE_REGEXS_STRINGS.iter().map(|regex| format!(r"(00|\+)?{regex}")).collect::<Vec<_>>().join("|")
}

static PHONE_REGEX_GLOBAL: LazyLock<Regex> = LazyLock::new(|| js::regex(&format!("({})", phone_alternatives()), true));
static PHONE_REGEX: LazyLock<Regex> = LazyLock::new(|| js::regex(&format!("^({})$", phone_alternatives()), true));
/// What the phone patterns match but most likely is no phone number: dates.
static SKIP_PHONE_REGEX: LazyLock<Regex> = LazyLock::new(|| js::regex("^(^[0-9]{4}-[0-9]{2}-[0-9]{2}$)$", true));

// The profile expressions have one capturing group, the username; look-around keeps them from
// matching inside strings like "blahttps://www.example.com".
const LINKEDIN_REGEX_STRING: &str = r"(?<!\w)(?:(?:http(?:s)?:\/\/)?(?:(?:(?:[a-z]+\.)?linkedin\.com\/(?:in|company)\/)([a-z0-9\-_%=]{2,60})(?![a-z0-9\-_%=])))(?:\/)?";
const INSTAGRAM_REGEX_STRING: &str = r"(?<!\w)(?:http(?:s)?:\/\/)?(?:(?:www\.)?(?:instagram\.com|instagr\.am)\/)(?!explore|_n|_u)([a-z0-9_.]{2,30})(?![a-z0-9_.])(?:/)?";
const TWITTER_RESERVED_PATHS: &str = r"oauth|account|tos|privacy|signup|home|hashtag|search|login|widgets|i|settings|start|share|intent|oct|messages|explore|notifications|jobs|compose\/post";
const X_SUBDOMAINS: &str = "business|help|about|blog|careers|developer|ads";
const FACEBOOK_RESERVED_PATHS: &str = r"rsrc\.php|apps|groups|events|l\.php|friends|images|photo.php|chat|ajax|dyi|common|policies|login|recover|reg|help|security|messages|marketplace|pages\/(?:create|merge|search)|live|bookmarks|games|fundraisers|saved|gaming|salesgroups|jobs|people|ads|ad_campaign|weather|offers|recommendations|crisisresponse|onthisday|developers|settings|connect|business|plugins|intern|sharer";
const YOUTUBE_REGEX_STRING: &str = r"(?<!\w)(?:https?:\/\/)?(?:youtu\.be\/|(?:www\.|m\.)?youtube\.com(?:(?:(?:\/(?:watch|v|embed|user|c(?:hannel)?)(?:\.php)?)?(?:\?[^ ]*v=|\/))|(?:(?:\/c)?\/@)))([a-zA-Z0-9\-_]{2,100})";
const TIKTOK_REGEX_STRING: &str = r"(?<!\w)(?:http(?:s)?:\/\/)?(?:(?:www|m)\.)?(?:tiktok\.com)\/(((?:(?:v|embed|trending)(?:\?shareId=|\/))[0-9]{2,50}(?![0-9]))|(?:@)[a-z0-9\-_\.]+((?:\/video\/)[0-9]{2,50}(?![0-9]))?)(?:\/)?";
const PINTEREST_REGEX_STRING: &str = r"(?<!\w)(?:http(?:s)?:\/\/)?(?:(?:(?:(?:www\.)?pinterest(?:\.com|(?:\.[a-z]{2}){1,2}))|(?:[a-z]{2})\.pinterest\.com)(?:\/))((pin\/[0-9]{2,50})|((?!pin)[a-z0-9\-_\.]+(\/[a-z0-9\-_\.]+)?))(?:\/)?";
const DISCORD_REGEX_STRING: &str = r"(?<!\w)(?:https?:\/\/)?(?:www\.)?((?:(?:(?:canary|ptb).)?(?:discord|discordapp)\.com\/channels(?:\/)[0-9]{2,50}(\/[0-9]{2,50})*)|(?:(?:(?:canary|ptb).)?(?:discord\.(?:com|me|li|gg|io)|discordapp\.com)(?:\/invite)?)\/(?!channels)[a-z0-9\-_]{2,50})(?:\/)?";

fn twitter_regex_string() -> String {
    format!(
        r#"(?<!\w)(?:http(?:s)?:\/\/)?(?:www.)?(?<!(?:{X_SUBDOMAINS})\.)(?:x|twitter)(?:.com)\/(?!(?:{TWITTER_RESERVED_PATHS})(?:[\'\"\?\.\/]|$))(?:@)?([a-z0-9_]{{1,15}})(?![a-z0-9_])(?:/)?"#
    )
}

fn facebook_regex_string() -> String {
    format!(
        r#"(?<!\w)(?:http(?:s)?:\/\/)?(?:www.)?(?:facebook.com|fb.com)\/(?!(?:{FACEBOOK_RESERVED_PATHS})(?:[\'\"\?\.\/]|$))(profile\.php\?id\=[0-9]{{3,20}}|pages\/[a-z0-9-_][a-z0-9-_\.\/]{{0,150}}|(?!pages|profile\.php)[a-z0-9-\.]{{5,51}}(?![a-z0-9\.]))(?:\/)?"#
    )
}

fn anchored(source: &str) -> Regex {
    js::regex(&format!("^{source}$"), true)
}

macro_rules! profile_regexes {
    ($($(#[$doc:meta])* $anchored:ident, $global:ident = $source:expr;)*) => {$(
        $(#[$doc])*
        /// The whole string.
        pub static $anchored: LazyLock<Regex> = LazyLock::new(|| anchored(&$source));
        $(#[$doc])*
        /// Searches a text.
        pub static $global: LazyLock<Regex> = LazyLock::new(|| js::regex(&$source, true));
    )*};
}

profile_regexes! {
    /// A LinkedIn profile or company URL, e.g. `https://www.linkedin.com/in/alan-turing`.
    LINKEDIN_REGEX, LINKEDIN_REGEX_GLOBAL = LINKEDIN_REGEX_STRING;
    /// An Instagram profile URL, e.g. `https://www.instagram.com/old_prague`.
    INSTAGRAM_REGEX, INSTAGRAM_REGEX_GLOBAL = INSTAGRAM_REGEX_STRING;
    /// A Twitter or X profile URL, e.g. `https://x.com/apify`.
    TWITTER_REGEX, TWITTER_REGEX_GLOBAL = twitter_regex_string();
    /// A Facebook profile or page URL, e.g. `https://www.facebook.com/apifytech`.
    FACEBOOK_REGEX, FACEBOOK_REGEX_GLOBAL = facebook_regex_string();
    /// A YouTube video, channel or user URL.
    YOUTUBE_REGEX, YOUTUBE_REGEX_GLOBAL = YOUTUBE_REGEX_STRING;
    /// A TikTok profile, video or embed URL.
    TIKTOK_REGEX, TIKTOK_REGEX_GLOBAL = TIKTOK_REGEX_STRING;
    /// A Pinterest profile, board or pin URL.
    PINTEREST_REGEX, PINTEREST_REGEX_GLOBAL = PINTEREST_REGEX_STRING;
    /// A Discord invite or channel URL.
    DISCORD_REGEX, DISCORD_REGEX_GLOBAL = DISCORD_REGEX_STRING;
}

/// Every match of `regex` in `text` (`text.match(regex)` with the `g` flag).
pub fn find_all(regex: &Regex, text: &str) -> Vec<String> {
    regex.find_iter(text).map_while(Result::ok).map(|found| found.as_str().to_owned()).collect()
}

fn is_match(regex: &Regex, text: &str) -> bool {
    regex.is_match(text).unwrap_or(false)
}

/// The email addresses in `text` (`emailsFromText`).
pub fn emails_from_text(text: &str) -> Vec<String> {
    find_all(&EMAIL_REGEX_GLOBAL, text)
}

/// The email addresses of the `mailto:` links among `urls` (`emailsFromUrls`). A link may hold
/// several addresses, separated by commas, and its query is ignored.
pub fn emails_from_urls<S: AsRef<str>>(urls: &[S]) -> Vec<String> {
    let mut emails = Vec::new();
    for url in urls {
        let url = url.as_ref();
        if url.is_empty() || !is_match(&EMAIL_URL_PREFIX_REGEX, url) {
            continue;
        }
        // `?` and `,` within an address must be percent-encoded, so splitting before decoding
        // is safe.
        let rest = EMAIL_URL_PREFIX_REGEX.replace(url, "");
        let addresses = rest.split('?').next().unwrap_or_default();
        for address in addresses.split(',') {
            let raw = js::trim(address);
            // A value that is not valid percent-encoding is kept as it is.
            let email =
                js::decode_uri_component(raw).map_or_else(|| raw.to_owned(), |email| js::trim(&email).to_owned());
            if is_match(&EMAIL_REGEX, &email) {
                emails.push(email);
            }
        }
    }
    emails
}

/// The likely phone numbers in `text` (`phonesFromText`): what matches one of the patterns,
/// has at least 7 digits and is not a date.
pub fn phones_from_text(text: &str) -> Vec<String> {
    find_all(&PHONE_REGEX_GLOBAL, text)
        .into_iter()
        .filter(|phone| {
            !phone.is_empty()
                && phone.chars().filter(char::is_ascii_digit).count() >= PHONE_MIN_DIGITS
                && !is_match(&SKIP_PHONE_REGEX, phone)
        })
        .collect()
}

/// The phone numbers of the `tel:`, `phone:`, `telephone:` and `callto:` links among `urls`
/// (`phonesFromUrls`). Parameters such as `;ext=89` are dropped; the number may contain the
/// visual separators `-`, `.`, `(`, `)` and spaces.
pub fn phones_from_urls<S: AsRef<str>>(urls: &[S]) -> Vec<String> {
    let mut phones = Vec::new();
    for url in urls {
        let url = url.as_ref();
        if url.is_empty() || !is_match(&PHONE_URL_PREFIX_REGEX, url) {
            continue;
        }
        let rest = PHONE_URL_PREFIX_REGEX.replace(url, "");
        let raw = js::trim(rest.split(';').next().unwrap_or_default());
        let phone = js::decode_uri_component(raw).map_or_else(|| raw.to_owned(), |phone| js::trim(&phone).to_owned());
        let bare: String = phone.chars().filter(|c| !matches!(c, '-' | '.' | '(' | ')' | ' ')).collect();
        if is_match(&PHONE_REGEX, &phone) || is_match(&PHONE_REGEX, &bare) {
            phones.push(phone);
        }
    }
    phones
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_expression_compiles() {
        for regex in [
            &EMAIL_REGEX,
            &EMAIL_REGEX_GLOBAL,
            &LINKEDIN_REGEX,
            &LINKEDIN_REGEX_GLOBAL,
            &INSTAGRAM_REGEX,
            &INSTAGRAM_REGEX_GLOBAL,
            &TWITTER_REGEX,
            &TWITTER_REGEX_GLOBAL,
            &FACEBOOK_REGEX,
            &FACEBOOK_REGEX_GLOBAL,
            &YOUTUBE_REGEX,
            &YOUTUBE_REGEX_GLOBAL,
            &TIKTOK_REGEX,
            &TIKTOK_REGEX_GLOBAL,
            &PINTEREST_REGEX,
            &PINTEREST_REGEX_GLOBAL,
            &DISCORD_REGEX,
            &DISCORD_REGEX_GLOBAL,
            &PHONE_REGEX,
            &PHONE_REGEX_GLOBAL,
            &SKIP_PHONE_REGEX,
        ] {
            LazyLock::force(regex);
        }
    }

    #[test]
    fn emails_and_phones() {
        assert_eq!(
            emails_from_text("Write to a.b@example.com or C@EXAMPLE.co.uk."),
            ["a.b@example.com", "C@EXAMPLE.co.uk"]
        );
        assert_eq!(
            emails_from_urls(&["mailto:a@b.com,c%40d.com?subject=x", "MAILTO:%zz@e.com", "https://x.com", ""]),
            // Not valid percent-encoding: kept as it is, and `%` may be part of an address.
            ["a@b.com", "c@d.com", "%zz@e.com"]
        );
        assert_eq!(phones_from_text("Call +420 775 123 456 or 2018-11-10 or 123-45"), ["+420 775 123 456"]);
        // crawlee#4531: the generic pattern does not cut these short.
        assert_eq!(
            phones_from_text("(51) 5667-9987 or (19)94138-9398\n1(262) 955-95-79 or 1(262)955.95.79\n(29) 5674-24332"),
            ["(51) 5667-9987", "(19)94138-9398", "1(262) 955-95-79", "1(262)955.95.79", "(29) 5674-24332"]
        );
        assert_eq!(
            phones_from_urls(&["tel://+1-555-123-4567;ext=89", "callto:123", "tel:+420775123456"]),
            ["+1-555-123-4567", "+420775123456"]
        );
    }

    #[test]
    fn profiles() {
        let text =
            "x https://www.linkedin.com/in/alan-turing/detail and twitter.com/apify, x.com/home/, help.x.com/abc";
        assert_eq!(find_all(&LINKEDIN_REGEX_GLOBAL, text), ["https://www.linkedin.com/in/alan-turing/"]);
        assert_eq!(find_all(&TWITTER_REGEX_GLOBAL, text), ["twitter.com/apify"]);
    }
}
