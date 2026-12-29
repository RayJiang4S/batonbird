fn main() {
    #[cfg(windows)]
    {
        if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
            let mut res = winres::WindowsResource::new();
            res.set("ProductName", "BatonBird");
            res.set("FileDescription", "BatonBird Windows Environment Preflight");
            res.set("CompanyName", "BatonBird Project");
            res.set("OriginalFilename", "batonbird-edr-smoke.exe");
            res.set("FileVersion", "0.17.0.0");
            res.set("ProductVersion", "0.17.0-smoke.1");
            res.set("LegalCopyright", "MIT License");
            res.compile().expect("embed Windows PE version resource");
        }
    }
    #[cfg(not(windows))]
    {
        if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
            println!(
                "cargo:warning=Skipping winres PE resource embedding during non-Windows build host execution"
            );
        }
    }
}
