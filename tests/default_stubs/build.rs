fn main() {
    tocin_defiant_build::configure()
        .compile_protos(&["proto/test.proto"], &["proto"])
        .unwrap();
    tocin_defiant_build::configure()
        .generate_default_stubs(true)
        .compile_protos(&["proto/test_default.proto"], &["proto"])
        .unwrap();
}
