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
    assert_eq!(
        parse("{ a: NumberInt(5), b: NumberInt('5') }"),
        json!({"a": {"$numberInt": "5"}, "b": {"$numberInt": "5"}})
    );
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

#[test]
fn iso_dates_may_leave_out_the_time_the_seconds_or_the_zone() {
    for (written, read) in [
        ("2026-01-01", "2026-01-01T00:00:00Z"),
        ("2026-01-01T10:30", "2026-01-01T10:30:00Z"),
        ("2026-01-01 10:30:15", "2026-01-01T10:30:15Z"),
        ("2026-01-01T10:30:15.250", "2026-01-01T10:30:15.250Z"),
        ("2026-01-01T10:30+02:00", "2026-01-01T10:30:00+02:00"),
    ] {
        assert_eq!(
            parse(&format!("{{ at: ISODate('{written}') }}")),
            json!({"at": {"$date": read}}),
            "{written}"
        );
    }
    assert_eq!(
        parse("{ at: new Date('2026-01-01') }"),
        json!({"at": {"$date": "2026-01-01T00:00:00Z"}})
    );
}

#[test]
fn a_date_may_be_given_in_milliseconds() {
    assert_eq!(
        parse("{ at: new Date(1767225600000) }"),
        json!({"at": {"$date": {"$numberLong": "1767225600000"}}})
    );
}

#[test]
fn a_local_time_is_refused_because_its_zone_is_unknown() {
    // JavaScript reads it in the time zone of the shell, ISODate in UTC.
    assert!(parse_relaxed("{ at: new Date('2026-01-01T10:00:00') }")
        .unwrap_err()
        .contains("time zone"));
}

#[test]
fn unreadable_dates_are_errors() {
    for date in [
        "'yesterday'",
        "'2026-02-30'",
        "'2026-01'",
        "'1767225600000'",
        "1.5",
        "''",
    ] {
        let error = parse_relaxed(&format!("{{ at: ISODate({date}) }}")).unwrap_err();
        assert!(error.contains("not a valid date"), "{date}: {error}");
    }
}

#[test]
fn numbers_json_cannot_hold_are_errors_instead_of_null() {
    for number in ["NaN", "Infinity", "-Infinity", "1e999", "-1e+999"] {
        let error = parse_relaxed(&format!("{{ n: {{ $ne: {number} }} }}")).unwrap_err();
        assert!(error.contains("$numberDouble"), "{number}: {error}");
    }
    assert_eq!(
        parse("{ NaN: 1, Infinity: 2, n: 1e3, h: 0x1e }"),
        json!({"NaN": 1, "Infinity": 2, "n": 1000.0, "h": 30})
    );
}

#[test]
fn a_call_ends_where_its_text_says() {
    for args in [
        "{ note: 'a) b' }",
        r#"{ note: 'say " hi' }"#,
        r#"{ note: "it's" }"#,
        r"{ note: 'it\'s) here' }",
        r"{ name: /\)|[)/]'/ }",
        "{ a: 1 /* it's ) */ }",
        "{ a: 1 // it's )\n }",
        "{ _id: ObjectId('65f0c0ffee0123456789abcd') }",
        "",
    ] {
        let text = format!("{args}).limit(1)");
        assert_eq!(split_call_args(&text), Some((args, ".limit(1)")), "{args}");
    }
    assert_eq!(split_call_args("{ note: 'open) }"), None);
    assert_eq!(split_call_args("{ a: 1 }"), None);
}

#[test]
fn arguments_are_split_only_at_their_own_commas() {
    assert_eq!(
        split_top_level_args("{ note: 'a } , { b' }, { note: 1 }"),
        ["{ note: 'a } , { b' }", "{ note: 1 }"]
    );
    assert_eq!(
        split_top_level_args("{ name: /}, {/ }, /* first, second */ { a: 'è, é' }"),
        ["{ name: /}, {/ }", "/* first, second */ { a: 'è, é' }"]
    );
    assert!(split_top_level_args("  ").is_empty());
}

#[test]
fn a_regular_expression_may_follow_a_comment() {
    assert_eq!(
        parse("{ a: /* any */ /x/ }"),
        json!({"a": {"$regularExpression": {"pattern": "x", "options": ""}}})
    );
}

#[test]
fn an_open_comment_is_an_error() {
    assert!(parse_relaxed("{ a: 1 } /* open")
        .unwrap_err()
        .contains("Unterminated comment"));
}

#[test]
fn new_is_dropped_only_before_a_helper() {
    assert_eq!(
        parse("{ new: 1, id: new ObjectId('65f0c0ffee0123456789abcd') }"),
        json!({"new": 1, "id": {"$oid": "65f0c0ffee0123456789abcd"}})
    );
    assert!(parse_relaxed("{ a: new 1 }").is_err());
}
