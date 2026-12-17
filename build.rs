use std::env;

fn main() {
    for name in [
        "BANYAN_BUILD_ID",
        "BANYAN_SOURCE_REV",
        "BANYAN_SOURCE_TREE_SHA256",
    ] {
        println!("cargo:rerun-if-env-changed={name}");
    }

    let build_id = env::var("BANYAN_BUILD_ID").unwrap_or_else(|_| "unreleased".to_owned());
    let source_rev = env::var("BANYAN_SOURCE_REV").unwrap_or_else(|_| "unknown".to_owned());
    let source_tree_sha256 =
        env::var("BANYAN_SOURCE_TREE_SHA256").unwrap_or_else(|_| "unknown".to_owned());

    assert!(
        safe_field(&build_id),
        "BANYAN_BUILD_ID contains a control character"
    );
    assert!(
        safe_field(&source_rev),
        "BANYAN_SOURCE_REV contains a control character"
    );
    assert!(
        source_tree_sha256 == "unknown"
            || (source_tree_sha256.len() == 64
                && source_tree_sha256
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())),
        "BANYAN_SOURCE_TREE_SHA256 must be 64 lowercase hexadecimal characters or unknown"
    );

    emit("BANYAN_BUILD_ID", &build_id);
    emit("BANYAN_SOURCE_REV", &source_rev);
    emit("BANYAN_SOURCE_TREE_SHA256", &source_tree_sha256);
}

fn safe_field(value: &str) -> bool {
    !value.chars().any(char::is_control)
}

fn emit(name: &str, value: &str) {
    println!("cargo:rustc-env={name}={value}");
}
