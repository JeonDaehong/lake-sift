//! On macOS the linker must be told that Python's own functions are found when the module is
//! loaded. Elsewhere, and for `cargo test`, which links Python in, nothing is needed.

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let set = |name| std::env::var_os(name).is_some();
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos")
        && set("CARGO_FEATURE_EXTENSION_MODULE")
    {
        println!("cargo:rustc-cdylib-link-arg=-undefined");
        println!("cargo:rustc-cdylib-link-arg=dynamic_lookup");
    }
}
