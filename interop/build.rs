fn main() {
    let proto = "proto/grpc/testing/test.proto";

    eprintln!("{}", tocin_protobuf_build::protoc());
    let path = std::env::var("PATH").unwrap_or_default();
    std::env::set_var("PATH", format!("{}:{}", path, tocin_protobuf_build::bin()));

    tocin_defiant_build::compile_protos(proto).unwrap();
    tocin_protobuf_build::CodeGen::new()
        .include("proto/grpc/testing")
        .inputs(["test.proto", "empty.proto", "messages.proto"])
        .compile()
        .unwrap();

    // prevent needing to rebuild if files (or deps) haven't changed
    println!("cargo:rerun-if-changed={proto}");
}
