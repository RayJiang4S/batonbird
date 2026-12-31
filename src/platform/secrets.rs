//! OS credential store abstraction (macOS Keychain / Windows Credential Manager).
use crate::lane_runtime::Result;

#[cfg(unix)]
pub fn secret_exists(service: &str, account: &str) -> bool {
    use std::process::{Command, Stdio};

    if service.is_empty() || account.is_empty() {
        return false;
    }
    // Deliberately omit `-w` so plaintext secret bytes are never read or printed.
    Command::new("/usr/bin/security")
        .env_clear()
        .args(["find-generic-password", "-s", service, "-a", account])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

#[cfg(unix)]
pub fn load_secret(service: &str, account: &str) -> Result<String> {
    use std::process::{Command, Stdio};

    if service.is_empty() || account.is_empty() {
        return Err("keychain_ref");
    }
    let output = Command::new("/usr/bin/security")
        .env_clear()
        .args(["find-generic-password", "-s", service, "-a", account, "-w"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .output()
        .map_err(|_| "keychain_exec")?;
    if !output.status.success() {
        return Err("keychain_missing");
    }
    let token = String::from_utf8(output.stdout)
        .map_err(|_| "keychain_utf8")?
        .trim_end_matches(['\r', '\n'])
        .to_owned();
    if token.is_empty() || token.bytes().any(|b| b.is_ascii_whitespace()) {
        return Err("keychain_format");
    }
    Ok(token)
}

#[cfg(windows)]
fn decode_credential_blob(bytes: &[u8]) -> Result<String> {
    let looks_utf16le = bytes.len() >= 2
        && bytes.len() % 2 == 0
        && bytes.iter().skip(1).step_by(2).any(|&b| b == 0);
    let raw = if looks_utf16le {
        let (chunks, _) = bytes.as_chunks::<2>();
        let units: Vec<u16> = chunks.iter().map(|&c| u16::from_le_bytes(c)).collect();
        String::from_utf16(&units).map_err(|_| "keychain_utf8")?
    } else {
        String::from_utf8(bytes.to_vec()).map_err(|_| "keychain_utf8")?
    };
    let token = raw.trim_end_matches(['\r', '\n', '\0']).to_owned();
    if token.is_empty() || token.bytes().any(|b| b.is_ascii_whitespace()) {
        return Err("keychain_format");
    }
    Ok(token)
}

#[cfg(windows)]
fn read_generic_cred(target: &str) -> Result<Option<String>> {
    use std::{ffi::c_void, ptr::null_mut};
    use windows_sys::Win32::{
        Foundation::{ERROR_NOT_FOUND, GetLastError},
        Security::Credentials::{CRED_TYPE_GENERIC, CREDENTIALW, CredFree, CredReadW},
    };

    let target_w = crate::platform::fs::to_wide_null(target);
    let mut ptr: *mut CREDENTIALW = null_mut();
    // SAFETY: valid NUL-terminated target string and output pointer.
    let ok = unsafe { CredReadW(target_w.as_ptr(), CRED_TYPE_GENERIC, 0, &mut ptr) };
    if ok == 0 {
        let err = unsafe { GetLastError() };
        if err == ERROR_NOT_FOUND {
            return Ok(None);
        }
        return Err("keychain_exec");
    }
    if ptr.is_null() {
        return Ok(None);
    }
    // SAFETY: `CredReadW` guarantees a valid `CREDENTIALW` until `CredFree`.
    let bytes = unsafe {
        let cred = &*ptr;
        let slice = if cred.CredentialBlob.is_null() || cred.CredentialBlobSize == 0 {
            &[]
        } else {
            std::slice::from_raw_parts(cred.CredentialBlob, cred.CredentialBlobSize as usize)
        };
        let owned = slice.to_vec();
        CredFree(ptr.cast::<c_void>());
        owned
    };
    decode_credential_blob(&bytes).map(Some)
}

#[cfg(windows)]
pub fn secret_exists(service: &str, account: &str) -> bool {
    use std::{ffi::c_void, ptr::null_mut};
    use windows_sys::Win32::Security::Credentials::{
        CRED_TYPE_GENERIC, CREDENTIALW, CredFree, CredReadW,
    };

    if service.is_empty() || account.is_empty() {
        return false;
    }
    for target in [
        format!("{service}:{account}"),
        format!("{service}/{account}"),
    ] {
        let target_w = crate::platform::fs::to_wide_null(&target);
        let mut ptr: *mut CREDENTIALW = null_mut();
        // SAFETY: valid NUL-terminated target string and output pointer.
        let ok = unsafe { CredReadW(target_w.as_ptr(), CRED_TYPE_GENERIC, 0, &mut ptr) };
        if ok != 0 {
            if !ptr.is_null() {
                // Immediately release without copying or decoding `CredentialBlob`.
                unsafe { CredFree(ptr.cast::<c_void>()) };
            }
            return true;
        }
    }
    false
}

#[cfg(windows)]
pub fn load_secret(service: &str, account: &str) -> Result<String> {
    if service.is_empty() || account.is_empty() {
        return Err("keychain_ref");
    }
    for target in [
        format!("{service}:{account}"),
        format!("{service}/{account}"),
    ] {
        if let Some(token) = read_generic_cred(&target)? {
            return Ok(token);
        }
    }
    Err("keychain_missing")
}

#[cfg(windows)]
pub fn store_secret(service: &str, account: &str, value: &str) -> Result<()> {
    use std::ptr::null_mut;
    use windows_sys::Win32::{
        Foundation::FILETIME,
        Security::Credentials::{
            CRED_PERSIST_LOCAL_MACHINE, CRED_TYPE_GENERIC, CREDENTIALW, CredWriteW,
        },
    };

    if service.is_empty() || account.is_empty() || value.is_empty() {
        return Err("keychain_ref");
    }
    let mut target_w = crate::platform::fs::to_wide_null(&format!("{service}:{account}"));
    let mut user_w = crate::platform::fs::to_wide_null(account);
    let mut blob = value.as_bytes().to_vec();
    let cred = CREDENTIALW {
        Flags: 0,
        Type: CRED_TYPE_GENERIC,
        TargetName: target_w.as_mut_ptr(),
        Comment: null_mut(),
        LastWritten: FILETIME {
            dwLowDateTime: 0,
            dwHighDateTime: 0,
        },
        CredentialBlobSize: blob.len() as u32,
        CredentialBlob: blob.as_mut_ptr(),
        Persist: CRED_PERSIST_LOCAL_MACHINE,
        AttributeCount: 0,
        Attributes: null_mut(),
        TargetAlias: null_mut(),
        UserName: user_w.as_mut_ptr(),
    };
    // SAFETY: `cred` and its buffers stay live for the duration of `CredWriteW`.
    if unsafe { CredWriteW(&cred, 0) } == 0 {
        return Err("keychain_exec");
    }
    Ok(())
}

#[cfg(windows)]
pub fn delete_secret(service: &str, account: &str) -> Result<()> {
    use windows_sys::Win32::Security::Credentials::{CRED_TYPE_GENERIC, CredDeleteW};
    let target_w = crate::platform::fs::to_wide_null(&format!("{service}:{account}"));
    // SAFETY: valid NUL-terminated target name.
    if unsafe { CredDeleteW(target_w.as_ptr(), CRED_TYPE_GENERIC, 0) } == 0 {
        return Err("keychain_missing");
    }
    Ok(())
}

#[cfg(test)]
mod common_tests {
    use super::*;

    #[test]
    fn secret_exists_rejects_empty_and_missing_slots() {
        assert!(!secret_exists("", "acct"));
        assert!(!secret_exists("svc", ""));
        assert!(!secret_exists(
            "batonbird-nonexistent-service-v0230",
            "missing-account-v0230"
        ));
    }
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;

    #[test]
    fn windows_credman_roundtrip_cleans_up() {
        let svc = "batonbird-unit-test";
        let acct = format!("tmp-{}", std::process::id());
        let _ = delete_secret(svc, &acct);
        store_secret(svc, &acct, "dummy-test-token").unwrap();
        assert_eq!(load_secret(svc, &acct).unwrap(), "dummy-test-token");
        delete_secret(svc, &acct).unwrap();
        assert_eq!(load_secret(svc, &acct), Err("keychain_missing"));
    }

    #[test]
    fn decode_credential_blob_handles_utf8_and_utf16le() {
        assert_eq!(decode_credential_blob(b"abc-token\n").unwrap(), "abc-token");
        let utf16: Vec<u8> = "abc-token"
            .encode_utf16()
            .flat_map(|u| u.to_le_bytes())
            .collect();
        assert_eq!(decode_credential_blob(&utf16).unwrap(), "abc-token");
    }
}
