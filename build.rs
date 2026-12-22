fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo::rerun-if-changed=proto");
    let files =
        ["collections_service.proto", "points_service.proto", "snapshots_service.proto", "health.proto"];
    let set = protox::compile(files, ["proto"])?;
    tonic_prost_build::configure().build_client(false).compile_fds(set)?;
    Ok(())
}
