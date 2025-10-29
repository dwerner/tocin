fn main() {
    tocin_defiant_build::configure()
        .build_client(false) // Skip client for now
        .out_dir("src/generated")
        .include_file("mod.rs")
        .compile_protos(&["proto/health.proto"], &["proto"])
        .unwrap();
}
