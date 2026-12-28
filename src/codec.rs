use thiserror::Error;

/// Errors that can occur during postcard serialization or deserialization.
#[derive(Debug, Error)]
pub enum CodecError {
    #[error("Serialization failed: {0}")]
    Serialization(String),

    #[error("Deserialization failed: {0}")]
    Deserialization(String),
}

/// Serialize a value to compact postcard bytes.
pub fn encode<T: serde::Serialize>(val: &T) -> Result<Vec<u8>, CodecError> {
    postcard::to_allocvec(val).map_err(|e| CodecError::Serialization(e.to_string()))
}

/// Deserialize a value from postcard bytes, rejecting any trailing bytes.
pub fn decode<'a, T: serde::Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, CodecError> {
    let (val, rest) =
        postcard::take_from_bytes(bytes).map_err(|e| CodecError::Deserialization(e.to_string()))?;
    if !rest.is_empty() {
        return Err(CodecError::Deserialization(format!(
            "unexpected {} trailing bytes",
            rest.len()
        )));
    }
    Ok(val)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postcard_roundtrip_and_rejects_garbage_and_trailing_bytes() {
        let value = (42u32, "hello".to_string());

        let mut bytes = encode(&value).expect("postcard encode");
        assert_eq!(
            decode::<(u32, String)>(&bytes).expect("postcard decode"),
            value
        );
        assert!(matches!(
            decode::<(u32, String)>(&[0xff]),
            Err(CodecError::Deserialization(_))
        ));

        bytes.push(0x00);
        assert!(matches!(
            decode::<(u32, String)>(&bytes),
            Err(CodecError::Deserialization(_))
        ));
    }
}
