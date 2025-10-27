fn main() {
    tocin_defiant_build::compile_protos("proto/result.proto").unwrap();
    tocin_defiant_build::compile_protos("proto/service.proto").unwrap();
    tocin_defiant_build::compile_protos("proto/stream.proto").unwrap();
    tocin_defiant_build::compile_protos("proto/same_name.proto").unwrap();
    tocin_defiant_build::compile_protos("proto/ambiguous_methods.proto").unwrap();
    tocin_defiant_build::compile_protos("proto/includer.proto").unwrap();
    tocin_defiant_build::configure()
        .extern_path(".root_crate_path.Animal", "crate::Animal")
        .compile_protos(&["proto/root_crate_path.proto"], &["."])
        .unwrap();
    tocin_defiant_build::configure()
        .skip_debug(["skip_debug.Test"])
        .skip_debug(["skip_debug.Output"])
        .build_client(true)
        .build_server(true)
        .compile_protos(&["proto/skip_debug.proto"], &["proto"])
        .unwrap();
    tocin_defiant_build::configure()
        .use_arc_self(true)
        .compile_protos(&["proto/use_arc_self.proto"], &["proto"])
        .unwrap();
}
