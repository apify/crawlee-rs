//! HTTP header helpers.

use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::js;

/// The delay a `Retry-After` header asks for: whole seconds, or an HTTP-date. Like
/// `parseRetryAfterHeader` in Crawlee for JS, `None` when the header is missing or unreadable,
/// and also when the delay is zero or already over. A zero delay would count as a rate limit
/// without holding the domain back.
pub fn parse_retry_after(value: Option<&str>, now: DateTime<Utc>) -> Option<Duration> {
    let value = js::trim(value?);
    if value.is_empty() {
        return None;
    }
    if value.bytes().all(|b| b.is_ascii_digit()) {
        let seconds: u64 = value.parse().ok()?;
        return (seconds > 0).then(|| Duration::from_secs(seconds));
    }
    (js::parse_date(value)? - now).to_std().ok().filter(|delay| !delay.is_zero())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seconds_and_dates() {
        let now = DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z").unwrap().with_timezone(&Utc);
        assert_eq!(parse_retry_after(Some(" 120 "), now), Some(Duration::from_secs(120)));
        assert_eq!(parse_retry_after(Some("0"), now), None);
        assert_eq!(parse_retry_after(Some("1.5"), now), None);
        assert_eq!(parse_retry_after(Some("Thu, 01 Jan 2026 00:00:30 GMT"), now), Some(Duration::from_secs(30)));
        assert_eq!(parse_retry_after(Some("Wed, 21 Oct 2015 07:28:00 GMT"), now), None);
        assert_eq!(parse_retry_after(None, now), None);
    }

    /// The results of `parseRetryAfterHeader` of Crawlee for JS, which reads dates with `Date.parse`.
    #[test]
    fn dates_as_javascript_reads_them() {
        let now = DateTime::parse_from_rfc3339("2099-10-21T07:27:30Z").unwrap().with_timezone(&Utc);
        for date in [
            "Wed, 21 Oct 2099 07:28:00 GMT",
            "Mon, 21 Oct 2099 07:28:00 GMT",
            "Wed Oct 21 07:28:00 2099",
            "Wed, 21-Oct-2099 07:28:00 UTC",
            "Wed 21 October 2099 07:28:00",
            "2099-10-21 07:28:00",
            "2099-10-21T09:28:00+0200",
            "2099/10/21 07:28",
            "10/21/2099 7:28 AM",
            "\u{feff}Wed, 21 Oct 2099 07:28:00 GMT",
        ] {
            assert_eq!(parse_retry_after(Some(date), now), Some(Duration::from_secs(30)), "{date}");
        }
        assert_eq!(parse_retry_after(Some("2099-10-22"), now), Some(Duration::from_secs(16 * 3600 + 32 * 60 + 30)));
        for invalid in ["tomorrow", "21 Oct 2099 25:00", "2099-13-01", "2099-10-21T07:28:60Z"] {
            assert_eq!(parse_retry_after(Some(invalid), now), None, "{invalid}");
        }
    }
}
