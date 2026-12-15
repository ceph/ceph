fn main() {
    let soname = std::env::var("RGW_ICEBERG_SONAME")
        .unwrap_or_else(|_| "librgw_iceberg.so.1".to_string());
    println!("cargo:rustc-link-arg-cdylib=-Wl,-soname,{soname}");
    println!("cargo:rerun-if-env-changed=RGW_ICEBERG_SONAME");
}
