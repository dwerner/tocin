fn main() {
    let protos = &["proto/test.proto"];

    tocin_defiant_build::configure()
        .compile_protos(protos, &["proto"])
        .unwrap();

    protos
        .iter()
        .for_each(|file| println!("cargo:rerun-if-changed={file}"));
}
