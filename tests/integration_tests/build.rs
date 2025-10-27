fn main() {
    tocin_defiant_build::compile_protos("proto/test.proto").unwrap();
    tocin_defiant_build::compile_protos("proto/stream.proto").unwrap();
}
