use super::*;

fn parse(text: &str) -> JsonValue {
    parse_relaxed(text).unwrap()
}

#[test]
fn strict_json_still_parses() {
    assert_eq!(
        parse(r#"{"status": "active", "n": 1}"#),
        json!({"status": "active", "n": 1})
    );
}

#[test]
fn unquoted_keys_and_single_quotes_parse() {
    assert_eq!(
        parse("{ status: 'active', $or: [ { n: { $gt: 5 } } ] }"),
        json!({"status": "active", "$or": [{"n": {"$gt": 5}}]})
    );
}

#[test]
fn trailing_commas_and_comments_are_tolerated() {
    assert_eq!(parse("{ a: 1, /* note */ b: 2, }"), json!({"a": 1, "b": 2}));
}

#[test]
fn key_order_is_kept() {
    let value = parse("{ z: 1, a: 1, m: -1 }");
    let keys: Vec<&String> = value.as_object().unwrap().keys().collect();
    assert_eq!(keys, ["z", "a", "m"]);
}

#[test]
fn object_id_and_uuid_helpers_become_extended_json() {
    assert_eq!(
        parse("{ _id: ObjectId('65f0c0ffee0123456789abcd') }"),
        json!({"_id": {"$oid": "65f0c0ffee0123456789abcd"}})
    );
    assert_eq!(
        parse(r#"{ _id: UUID("00f5cca7-0987-4c5f-87d4-5671e95697c8") }"#),
        json!({"_id": {"$uuid": "00f5cca7-0987-4c5f-87d4-5671e95697c8"}})
    );
}

#[test]
fn date_helpers_all_mean_a_date() {
    let expected = json!({"at": {"$date": "2026-01-01T00:00:00Z"}});
    assert_eq!(parse("{ at: ISODate('2026-01-01T00:00:00Z') }"), expected);
    assert_eq!(parse("{ at: new Date('2026-01-01T00:00:00Z') }"), expected);
    assert_eq!(parse("{ at: Date('2026-01-01T00:00:00Z') }"), expected);
}

#[test]
fn number_helpers() {
    assert_eq!(
        parse("{ n: NumberLong('9007199254740993') }"),
        json!({"n": {"$numberLong": "9007199254740993"}})
    );
    assert_eq!(
        parse("{ n: NumberLong(5) }"),
        json!({"n": {"$numberLong": "5"}})
    );
    assert_eq!(parse("{ n: NumberInt(5) }"), json!({"n": 5}));
    assert_eq!(
        parse("{ p: NumberDecimal('1.50') }"),
        json!({"p": {"$numberDecimal": "1.50"}})
    );
}

#[test]
fn regex_literals_become_regular_expressions() {
    assert_eq!(
        parse("{ name: /^ana/i }"),
        json!({"name": {"$regularExpression": {"pattern": "^ana", "options": "i"}}})
    );
    assert_eq!(
        parse(r"{ $or: [ { a: /x\/y/ }, { b: /[/]/ } ] }"),
        json!({"$or": [
            {"a": {"$regularExpression": {"pattern": r"x\/y", "options": ""}}},
            {"b": {"$regularExpression": {"pattern": "[/]", "options": ""}}}
        ]})
    );
}

#[test]
fn helpers_and_slashes_inside_strings_are_left_alone() {
    assert_eq!(
        parse("{ note: 'call ObjectId(1) or /x/ now', url: 'a/b/c' }"),
        json!({"note": "call ObjectId(1) or /x/ now", "url": "a/b/c"})
    );
}

#[test]
fn an_identifier_that_only_starts_like_a_helper_is_untouched() {
    assert_eq!(
        parse("{ ObjectIdx: 1, Dates: 2 }"),
        json!({"ObjectIdx": 1, "Dates": 2})
    );
}

#[test]
fn bad_input_is_an_error_with_a_reason() {
    assert!(parse_relaxed("status = 'active'").is_err());
    assert!(parse_relaxed("{ a: ").is_err());
    assert!(parse_relaxed("{ a: ObjectId() }")
        .unwrap_err()
        .contains("needs a value"));
    assert!(parse_relaxed("{ a: ObjectId({}) }")
        .unwrap_err()
        .contains("string or a number"));
    assert!(parse_relaxed("{ a: ObjectId('x' }")
        .unwrap_err()
        .contains("closing parenthesis"));
    assert!(parse_relaxed("{ a: 'open }")
        .unwrap_err()
        .contains("Unterminated string"));
    assert!(parse_relaxed("{ a: /open }")
        .unwrap_err()
        .contains("Unterminated regular"));
}
