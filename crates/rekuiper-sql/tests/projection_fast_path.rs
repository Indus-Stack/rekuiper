use rekuiper_sql::{Evaluator, Parser, RuleState};
use serde_json::{json, Value};
use std::collections::HashMap;

#[test]
fn shared_projection_matches_exact_integer_evaluation_on_pool_hits_and_misses() {
    let state = RuleState::default();
    for expr in [
        "v + 1",
        "(v + 1) - v",
        "(v * 3 + 5) - (v * 3)",
        "(v - 1) + v",
        "(v * 2) - v",
    ] {
        let stmt = Parser::new(&format!("SELECT {expr} AS result FROM s"))
            .parse_select()
            .unwrap();
        let names = Evaluator::select_field_names(&stmt);
        for v in [
            i64::MIN / 2,
            -9_007_199_254_740_993,
            -17,
            0,
            11,
            3_002_399_751_580_331,
            9_007_199_254_740_991,
            9_007_199_254_740_992,
            9_007_199_254_740_993,
            i64::MAX / 2,
        ] {
            let input: HashMap<String, Value> = HashMap::from([("v".into(), json!(v))]);
            let expected =
                Evaluator::eval_stateful_expr_fallible(&stmt.fields[0], &input, &state).unwrap();
            for recycle in [true, false] {
                let mut output = Evaluator::eval_select_stateful_with_names_shared(
                    &stmt, &names, &input, &state,
                )
                .unwrap()
                .unwrap();
                assert_eq!(output["result"], expected, "{expr}, v={v}");
                assert!(output["result"].is_i64());
                if recycle {
                    output.recycle_to_output_pool();
                }
            }
        }
    }
}

#[test]
fn shared_projection_preserves_float_and_error_paths() {
    let state = RuleState::default();
    for (expr, expected) in [
        ("v + 0.5", Some(7.5)),
        ("v / 2", Some(3.5)),
        ("v / 0", None),
    ] {
        let stmt = Parser::new(&format!("SELECT {expr} AS result FROM s"))
            .parse_select()
            .unwrap();
        let names = Evaluator::select_field_names(&stmt);
        let input: HashMap<String, Value> = HashMap::from([("v".into(), json!(7))]);
        let output =
            Evaluator::eval_select_stateful_with_names_shared(&stmt, &names, &input, &state);
        if let Some(v) = expected {
            assert_eq!(output.unwrap().unwrap()["result"].as_f64(), Some(v));
        } else {
            assert!(output.unwrap_err().contains("divided by zero"));
        }
    }
}
