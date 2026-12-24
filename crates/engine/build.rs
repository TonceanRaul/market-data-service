fn main() {
    println!("cargo:rerun-if-changed=cpp");
    cc::Build::new()
        .cpp(true)
        .std("c++20")
        .files(["cpp/engine.cpp", "cpp/normalize.cpp", "cpp/book.cpp"])
        .flag_if_supported("-pthread")
        .compile("md_engine");
}
