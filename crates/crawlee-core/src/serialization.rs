//! Gzipped JSON arrays (`serializeArray` and `deserializeArray` of Crawlee for JS), in which a
//! request list saves its requests.

use std::io::{self, Write};

use serde::Serialize;
use serde::de::DeserializeOwned;

/// `data` as a gzipped JSON array, written as it is compressed rather than as one JSON text
/// first.
pub fn serialize_array<T: Serialize>(data: &[T]) -> io::Result<Vec<u8>> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    serde_json::to_writer(&mut encoder, data)?;
    encoder.flush()?;
    encoder.finish()
}

/// The items of a gzipped JSON array, as [`serialize_array`] writes it, read as it is
/// decompressed.
pub fn deserialize_array<T: DeserializeOwned>(compressed: &[u8]) -> io::Result<Vec<T>> {
    let reader = io::BufReader::new(flate2::read::GzDecoder::new(compressed));
    Ok(serde_json::from_reader(reader)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    #[test]
    fn arrays_round_trip_through_gzip() {
        let items = vec![json!({ "url": "https://a.dev/" }), json!(1), json!("x")];
        let compressed = serialize_array(&items).unwrap();
        assert_eq!(&compressed[..2], [0x1f, 0x8b]);
        assert_eq!(deserialize_array::<Value>(&compressed).unwrap(), items);
        assert!(deserialize_array::<Value>(b"not gzip").is_err());
    }
}
