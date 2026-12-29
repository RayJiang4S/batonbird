fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    #[cfg(windows)]
    {
        if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
            let version =
                std::env::var("CARGO_PKG_VERSION").unwrap_or_else(|_| "0.17.0".to_owned());
            let file_version = format!("{version}.0");
            let mut res = winres::WindowsResource::new();
            res.set("ProductName", "BatonBird");
            res.set("FileDescription", "BatonBird Multi-Bot AI Router");
            res.set("CompanyName", "BatonBird Project");
            res.set("OriginalFilename", "batonbird-daemon.exe");
            res.set("FileVersion", &file_version);
            res.set("ProductVersion", &version);
            res.set("LegalCopyright", "MIT License");
            res.compile().expect("embed Windows PE version resource");
        }
    }
}
