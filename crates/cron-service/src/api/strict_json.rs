//! Reads the JSON in the body of a call.
//!
//! serde, the library that does the work, accepts more than the API describes:
//! an array in place of an object, with the values in the order in which our
//! code happens to have the fields, and `{"OFF":null}` in place of `"OFF"`. Some
//! caller would come to depend on it, and then a field could not be added any
//! more. The functions here accept only what is described.

use std::fmt;
use std::marker::PhantomData;

use axum::body::Bytes;
use axum::extract::rejection::BytesRejection;
use axum::http::StatusCode;
use serde::de::value::MapAccessDeserializer;
use serde::de::{DeserializeOwned, IntoDeserializer, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};

use super::error::ApiError;

/// Reads a body that is one JSON object.
pub fn read<T: DeserializeOwned>(body: Result<Bytes, BytesRejection>) -> Result<T, ApiError> {
    // The answer of axum to a body that it cannot read would not be JSON.
    let body = body.map_err(|rejection| match rejection.status() {
        StatusCode::PAYLOAD_TOO_LARGE => ApiError::TooLarge,
        _ => ApiError::Validation("the request body could not be read".to_owned()),
    })?;
    parse(&body)
}

pub fn parse<T: DeserializeOwned>(body: &[u8]) -> Result<T, ApiError> {
    if body.is_empty() {
        let message = "the request has no body, and needs one with a JSON object";
        return Err(ApiError::Validation(message.to_owned()));
    }
    let mut json = serde_json::Deserializer::from_slice(body);
    let parsed = object(&mut json).and_then(|parsed| json.end().map(|()| parsed));
    parsed.map_err(|error| ApiError::Validation(error.to_string()))
}

/// Reads a field that is an object. For `#[serde(deserialize_with)]`.
pub fn object<'de, D: Deserializer<'de>, T: Deserialize<'de>>(json: D) -> Result<T, D::Error> {
    struct Object<T>(PhantomData<T>);

    impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
        type Value = T;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an object")
        }

        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
            T::deserialize(MapAccessDeserializer::new(map))
        }
    }

    json.deserialize_map(Object(PhantomData))
}

/// Reads a field that is one of a few words, such as `OFF`. It is used like
/// `object`.
pub fn word<'de, D: Deserializer<'de>, T: Deserialize<'de>>(json: D) -> Result<T, D::Error> {
    T::deserialize(String::deserialize(json)?.into_deserializer())
}

/// Reads the text that a target gets. Many callers want to send JSON and put it
/// here as it is, so the error says how to do it. It is used like `object`.
pub fn input<'de, D: Deserializer<'de>>(json: D) -> Result<String, D::Error> {
    struct Input;

    impl Visitor<'_> for Input {
        type Value = String;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(
                r#"Input to be a string, and JSON in it to be escaped, as in "{\"order\":42}","#,
            )
        }

        fn visit_str<E: serde::de::Error>(self, text: &str) -> Result<String, E> {
            Ok(text.to_owned())
        }

        fn visit_string<E: serde::de::Error>(self, text: String) -> Result<String, E> {
            Ok(text)
        }
    }

    json.deserialize_string(Input)
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::super::json::ScheduleRequestBody;
    use super::*;

    fn error_of(body: &Value) -> Option<String> {
        match parse::<ScheduleRequestBody>(body.to_string().as_bytes()) {
            Ok(_) => None,
            Err(ApiError::Validation(message)) => Some(message),
            Err(other) => panic!("unexpected error {other:?}"),
        }
    }

    #[test]
    fn an_array_is_no_object() {
        let body = json!({
            "ScheduleExpression": "rate(1 hour)",
            "FlexibleTimeWindow": { "Mode": "FLEXIBLE", "MaximumWindowInMinutes": 5 },
            "Target": { "Url": "https://example.com/", "Input": "", "RetryPolicy": {} },
        });
        assert_eq!(error_of(&body), None);

        let whole = json!([
            "rate(1 hour)",
            null,
            null,
            null,
            body["FlexibleTimeWindow"],
            body["Target"],
            null
        ]);
        let expected = "invalid type: sequence, expected an object at line 1 column 0";
        assert_eq!(error_of(&whole), Some(expected.to_owned()));
        for (field, values) in [
            ("/FlexibleTimeWindow", json!(["FLEXIBLE", 5])),
            ("/Target", json!(["https://example.com/", "", {}])),
            ("/Target/RetryPolicy", json!([3, 60])),
        ] {
            let mut body = body.clone();
            *body.pointer_mut(field).unwrap() = values;
            let error = error_of(&body).unwrap();
            assert!(error.contains("expected an object"), "{field}: {error}");
        }
    }

    #[test]
    fn a_mistake_that_many_make_gets_help() {
        let input = |input: Value| {
            let target = json!({ "Url": "https://example.com/", "Input": input });
            error_of(&json!({ "ScheduleExpression": "rate(1 hour)", "Target": target }))
        };
        assert_eq!(input(json!(r#"{"order":42}"#)), None);
        for json in [json!({ "order": 42 }), json!([1]), json!(1), json!(null)] {
            let error = input(json).unwrap();
            let help = r#"expected Input to be a string, and JSON in it to be escaped, as in "{\"order\":42}","#;
            assert!(error.contains(help), "{error}");
        }

        let Err(ApiError::Validation(error)) = parse::<ScheduleRequestBody>(b"") else {
            panic!("an empty body was accepted");
        };
        assert!(error.contains("has no body"), "{error}");
    }

    #[test]
    fn a_word_is_a_text() {
        let mode = |mode: Value| {
            let window = json!({ "Mode": mode });
            error_of(&json!({
                "ScheduleExpression": "rate(1 hour)",
                "FlexibleTimeWindow": window,
                "Target": { "Url": "https://example.com/" },
            }))
        };
        assert_eq!(mode(json!("OFF")), None);
        let error = mode(json!({ "OFF": null })).unwrap();
        assert!(error.contains("expected a string"), "{error}");
        let error = mode(json!("ON")).unwrap();
        assert!(error.contains("expected `OFF` or `FLEXIBLE`"), "{error}");
    }
}
