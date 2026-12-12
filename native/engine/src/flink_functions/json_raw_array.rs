use super::json_path::{write_container, write_scalar, Path, Reader, Value};
use arrow::array::{Array, ArrayRef, StringArray, StringBuilder};
use arrow::datatypes::DataType;
use std::fmt::Write;
use std::sync::Arc;

pub(crate) fn evaluate(array: &ArrayRef, caches: &[ArrayRef], absent: bool) -> Option<ArrayRef> {
    let documents = array.as_any().downcast_ref::<StringArray>()?;
    let cache = caches
        .first()
        .filter(|cache| cache.data_type() != &DataType::Null)
        .map(streamfusion_bridge::JavaStringCacheColumn::new);
    let root = Path::parse("$", "13.0")?;
    let mut reader = Reader::new(4000);
    let mut output = StringBuilder::with_capacity(documents.len(), documents.values().len());
    for (row, document) in documents.iter().enumerate() {
        let Some(document) = document else {
            output.append_value(if absent { "[]" } else { "[null]" });
            continue;
        };
        // Short ASCII documents cannot grow Jackson's recycled token buffer.
        // Replay the whole batch through the generated evaluator for other inputs or parse errors.
        if document.len() > 4000
            || !document.is_ascii()
            || document.contains("\\u")
            || cache
                .as_ref()
                .and_then(|cache| cache.value(row))
                .is_some_and(|original| !original.iter().copied().eq(document.encode_utf16()))
        {
            return None;
        }
        let document = document.trim_matches(|c| c <= '\u{20}');
        if document.is_empty() {
            output.append_value(if absent { "[]" } else { "[null]" });
            continue;
        }
        output.write_char('[').ok()?;
        if let Some(result) =
            reader.write_query_container(&root, document, "WITHOUT_ARRAY", &mut output)
        {
            result.ok()?;
        } else {
            match reader.read_raw(&root, document).ok()? {
                Value::CapturedContainer(raw) => write_container(raw, false, &mut output).ok()?,
                scalar => write_scalar(scalar, false, &mut output).ok()?,
            }
        }
        output.write_char(']').ok()?;
        super::check_string_capacity(output.values_slice().len(), 0).ok()?;
        output.append_value("");
    }
    Some(Arc::new(output.finish()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonicalizes_each_raw_value_under_the_constructor_policy() {
        let input: ArrayRef = Arc::new(StringArray::from(vec![
            None,
            Some(" "),
            Some("null"),
            Some(" -0.00 "),
            Some(r#"{"z":0,"a":[true,1.00],"z":1}"#),
            Some(r#""a b""#),
        ]));
        for absent in [false, true] {
            let expected_null = if absent { "[]" } else { "[null]" };
            let actual = evaluate(&input, &[], absent).expect("admitted raw JSON batch");
            assert_eq!(
                actual.as_any().downcast_ref::<StringArray>(),
                Some(&StringArray::from(vec![
                    expected_null,
                    expected_null,
                    "[null]",
                    "[0.00]",
                    r#"[{"a":[true,1.00],"z":1}]"#,
                    r#"["a b"]"#,
                ]))
            );
        }
    }

    #[test]
    fn malformed_or_unqualified_input_replays_the_entire_batch() {
        for document in ["{", r#""\uD800""#, "\"é\""] {
            let input: ArrayRef = Arc::new(StringArray::from(vec!["{}", document]));
            assert!(evaluate(&input, &[], true).is_none());
        }
    }
}
