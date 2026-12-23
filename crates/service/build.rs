fn main() -> Result<(), Box<dyn std::error::Error>> {
    let out = std::path::PathBuf::from(std::env::var("OUT_DIR")?);
    tonic_prost_build::configure()
        .file_descriptor_set_path(out.join("market_data.bin")) // for gRPC reflection (grpcurl)
        .compile_protos(&["proto/market_data.proto"], &["proto"])?;
    Ok(())
}
