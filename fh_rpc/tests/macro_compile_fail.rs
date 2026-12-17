#![cfg(feature = "macros")]

#[test]
fn macro_compile_fail_negatives() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/*.rs");
    t.pass("tests/ui_pass/*.rs");
}
