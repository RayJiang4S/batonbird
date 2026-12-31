//! Content-addressed, compressed, AES-256-GCM encrypted `.bbtp` Teleport bundles.
//!
//! Wire format:
//! - `MAGIC`: `BBTP\x00\x01` (6 bytes)
//! - `kdf_mode`: `1` = HKDF-SHA256 (federation secret), `2` = PBKDF2-HMAC-SHA256 (passphrase)
//! - `salt`: `[u8; 32]`
//! - `nonce`: `[u8; 12]`
//! - `aad_len`: `u32` big-endian
//! - `aad`: UTF-8 JSON header (`bundle_id`, `schemaVersion`, `kdf_mode`)
//! - `ciphertext`: `AES-256-GCM(key, nonce, aad, gzip(TeleportPayload JSON))`
use super::manifest::{
    CarriedAsset, ZeroSecretManifest, is_safe_bundle_asset_path, scan_bytes_for_secrets,
};
use crate::{
    daemon::{
        federation::auth::sha256_hex,
        ir::{CanonicalIrManifest, FidelityLevel, IrEvent, IrStore},
    },
    lane_runtime::Result,
};
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use ring::{
    aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey},
    hkdf, pbkdf2,
    rand::{SecureRandom, SystemRandom},
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    io::{Read, Write},
    num::NonZeroU32,
};

pub const BBTP_MAGIC: &[u8; 6] = b"BBTP\x00\x01";
pub const BBTP_MANIFEST_MEDIA_TYPE: &str = "application/vnd.batonbird.teleport.manifest.v1+json";
pub const BBTP_IR_MEDIA_TYPE: &str = "application/vnd.batonbird.canonical-ir.v1+ndjson";
pub const BBTP_ASSET_MEDIA_TYPE: &str = "application/octet-stream";
pub const MAX_TELEPORT_BUNDLE_BYTES: usize = 100 * 1024 * 1024;
pub const MAX_DECOMPRESSED_BYTES: u64 = 128 * 1024 * 1024;
pub const PBKDF2_ITERATIONS: u32 = 600_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BundleKdfMode {
    HkdfFederation = 1,
    Pbkdf2Passphrase = 2,
}

impl BundleKdfMode {
    fn from_byte(b: u8) -> Result<Self> {
        match b {
            1 => Ok(Self::HkdfFederation),
            2 => Ok(Self::Pbkdf2Passphrase),
            _ => Err("teleport_bundle_kdf_invalid"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BundleCloneMeta {
    pub clone_id: String,
    pub owner_bot: String,
    pub name: String,
    pub engine: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<String>,
    pub trust_domain: String,
    pub sandbox: bool,
    pub fencing_epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_brief: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BundleLayerDescriptor {
    pub layer: String,
    #[serde(rename = "mediaType")]
    pub media_type: String,
    pub path: String,
    pub size: usize,
    pub sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeleportManifest {
    #[serde(rename = "schemaVersion")]
    pub schema_version: u32,
    #[serde(rename = "mediaType")]
    pub media_type: String,
    pub bundle_id: String,
    pub created_epoch: i64,
    pub source_node: String,
    pub source_os: String,
    pub target_kind: String,
    pub fidelity: FidelityLevel,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fidelity_notes: Vec<String>,
    pub clone_meta: BundleCloneMeta,
    #[serde(default)]
    pub zero_secret_manifest: ZeroSecretManifest,
    pub layers: Vec<BundleLayerDescriptor>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TeleportPayload {
    pub manifest: TeleportManifest,
    pub ir_manifest: CanonicalIrManifest,
    pub ir_events_ndjson: Vec<u8>,
    #[serde(default)]
    pub assets: Vec<CarriedAsset>,
}

fn derive_key(mode: BundleKdfMode, secret: &[u8], salt: &[u8; 32]) -> Result<[u8; 32]> {
    if secret.is_empty() {
        return Err("teleport_bundle_key_empty");
    }
    let mut key = [0u8; 32];
    match mode {
        BundleKdfMode::HkdfFederation => {
            let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, salt).extract(secret);
            let info = [b"batonbird-teleport-bbtp-v1".as_slice()];
            let okm = prk
                .expand(&info, hkdf::HKDF_SHA256)
                .map_err(|_| "teleport_bundle_kdf")?;
            okm.fill(&mut key).map_err(|_| "teleport_bundle_kdf")?;
        }
        BundleKdfMode::Pbkdf2Passphrase => {
            let iters = NonZeroU32::new(PBKDF2_ITERATIONS).ok_or("teleport_bundle_kdf")?;
            pbkdf2::derive(pbkdf2::PBKDF2_HMAC_SHA256, iters, salt, secret, &mut key);
        }
    }
    Ok(key)
}

/// Pack, compress (`gzip`), and AEAD-encrypt (`AES-256-GCM`) a Teleport bundle.
/// Returns `(bbtp_bytes, bundle_sha256)`.
pub fn seal_bundle(
    payload: &mut TeleportPayload,
    mode: BundleKdfMode,
    secret: &[u8],
) -> Result<(Vec<u8>, String)> {
    // Recompute content-addressed layer descriptors and run Zero-Secret checks on Layer C.
    let mut layers = Vec::with_capacity(2 + payload.assets.len());
    let ir_manifest_bytes =
        serde_json::to_vec(&payload.ir_manifest).map_err(|_| "teleport_bundle_encode")?;
    layers.push(BundleLayerDescriptor {
        layer: "B".to_owned(),
        media_type: "application/json".to_owned(),
        path: "ir/manifest.json".to_owned(),
        size: ir_manifest_bytes.len(),
        sha256: sha256_hex(&ir_manifest_bytes),
    });
    layers.push(BundleLayerDescriptor {
        layer: "B".to_owned(),
        media_type: BBTP_IR_MEDIA_TYPE.to_owned(),
        path: "ir/events.ndjson".to_owned(),
        size: payload.ir_events_ndjson.len(),
        sha256: sha256_hex(&payload.ir_events_ndjson),
    });
    for asset in &payload.assets {
        if !is_safe_bundle_asset_path(&asset.rel_path) {
            return Err("teleport_carry_path_forbidden");
        }
        scan_bytes_for_secrets(&asset.rel_path, &asset.bytes)?;
        layers.push(BundleLayerDescriptor {
            layer: "C".to_owned(),
            media_type: BBTP_ASSET_MEDIA_TYPE.to_owned(),
            path: format!("assets/{}", asset.rel_path.replace('\\', "/")),
            size: asset.bytes.len(),
            sha256: sha256_hex(&asset.bytes),
        });
    }
    payload.manifest.layers = layers;
    payload.manifest.schema_version = 1;
    payload.manifest.media_type = BBTP_MANIFEST_MEDIA_TYPE.to_owned();

    let raw_json = serde_json::to_vec(payload).map_err(|_| "teleport_bundle_encode")?;
    let mut gz = GzEncoder::new(Vec::new(), Compression::default());
    gz.write_all(&raw_json)
        .map_err(|_| "teleport_bundle_compress")?;
    let mut compressed = gz.finish().map_err(|_| "teleport_bundle_compress")?;

    let rng = SystemRandom::new();
    let mut salt = [0u8; 32];
    let mut nonce_bytes = [0u8; 12];
    rng.fill(&mut salt).map_err(|_| "teleport_bundle_rng")?;
    rng.fill(&mut nonce_bytes)
        .map_err(|_| "teleport_bundle_rng")?;
    let key_bytes = derive_key(mode, secret, &salt)?;
    let unbound =
        UnboundKey::new(&AES_256_GCM, &key_bytes).map_err(|_| "teleport_bundle_crypto")?;
    let key = LessSafeKey::new(unbound);

    let aad_bytes = serde_json::to_vec(&json!({
        "schemaVersion": 1,
        "bundle_id": payload.manifest.bundle_id,
        "kdf_mode": mode as u8,
    }))
    .map_err(|_| "teleport_bundle_encode")?;
    let nonce = Nonce::assume_unique_for_key(nonce_bytes);
    key.seal_in_place_append_tag(nonce, Aad::from(&aad_bytes), &mut compressed)
        .map_err(|_| "teleport_bundle_encrypt")?;

    let mut out = Vec::with_capacity(6 + 1 + 32 + 12 + 4 + aad_bytes.len() + compressed.len());
    out.extend_from_slice(BBTP_MAGIC);
    out.push(mode as u8);
    out.extend_from_slice(&salt);
    out.extend_from_slice(&nonce_bytes);
    out.extend_from_slice(&(aad_bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(&aad_bytes);
    out.extend_from_slice(&compressed);

    if out.len() > MAX_TELEPORT_BUNDLE_BYTES {
        return Err("teleport_bundle_too_large");
    }
    let sha = sha256_hex(&out);
    Ok((out, sha))
}

/// Decrypt, decompress (bounded), deserialize, and verify every layer SHA-256 + Zero-Secret guard.
pub fn open_bundle(
    bbtp_bytes: &[u8],
    expected_mode: Option<BundleKdfMode>,
    secret: &[u8],
) -> Result<TeleportPayload> {
    if bbtp_bytes.len() > MAX_TELEPORT_BUNDLE_BYTES {
        return Err("teleport_bundle_too_large");
    }
    if bbtp_bytes.len() < 6 + 1 + 32 + 12 + 4 + 16 {
        return Err("teleport_bundle_truncated");
    }
    if &bbtp_bytes[..6] != BBTP_MAGIC {
        return Err("teleport_bundle_magic");
    }
    let mode = BundleKdfMode::from_byte(bbtp_bytes[6])?;
    if let Some(exp) = expected_mode
        && mode != exp
    {
        return Err("teleport_bundle_kdf_mismatch");
    }
    let mut salt = [0u8; 32];
    salt.copy_from_slice(&bbtp_bytes[7..39]);
    let mut nonce_bytes = [0u8; 12];
    nonce_bytes.copy_from_slice(&bbtp_bytes[39..51]);
    let aad_len = u32::from_be_bytes([
        bbtp_bytes[51],
        bbtp_bytes[52],
        bbtp_bytes[53],
        bbtp_bytes[54],
    ]) as usize;
    if aad_len > 4096 || 55 + aad_len >= bbtp_bytes.len() {
        return Err("teleport_bundle_corrupt");
    }
    let aad_bytes = &bbtp_bytes[55..55 + aad_len];
    let mut ct = bbtp_bytes[55 + aad_len..].to_vec();

    let key_bytes = derive_key(mode, secret, &salt)?;
    let unbound =
        UnboundKey::new(&AES_256_GCM, &key_bytes).map_err(|_| "teleport_bundle_crypto")?;
    let key = LessSafeKey::new(unbound);
    let nonce = Nonce::assume_unique_for_key(nonce_bytes);
    let plain_gz = key
        .open_in_place(nonce, Aad::from(aad_bytes), &mut ct)
        .map_err(|_| "teleport_bundle_decrypt_failed")?;

    let decoder = GzDecoder::new(&*plain_gz);
    let mut raw_json = Vec::new();
    decoder
        .take(MAX_DECOMPRESSED_BYTES + 1)
        .read_to_end(&mut raw_json)
        .map_err(|_| "teleport_bundle_decompress")?;
    if raw_json.len() as u64 > MAX_DECOMPRESSED_BYTES {
        return Err("teleport_bundle_too_large");
    }

    let payload: TeleportPayload =
        serde_json::from_slice(&raw_json).map_err(|_| "teleport_bundle_schema")?;
    if payload.manifest.schema_version != 1 {
        return Err("teleport_bundle_version");
    }
    let aad_json: serde_json::Value =
        serde_json::from_slice(aad_bytes).map_err(|_| "teleport_bundle_aad_mismatch")?;
    if aad_json["bundle_id"].as_str() != Some(payload.manifest.bundle_id.as_str())
        || aad_json["kdf_mode"].as_u64() != Some(mode as u64)
    {
        return Err("teleport_bundle_aad_mismatch");
    }
    verify_payload_layers(&payload)?;
    Ok(payload)
}

pub fn verify_payload_layers(payload: &TeleportPayload) -> Result<()> {
    let ir_manifest_bytes =
        serde_json::to_vec(&payload.ir_manifest).map_err(|_| "teleport_bundle_encode")?;
    let find_layer = |path: &str| payload.manifest.layers.iter().find(|l| l.path == path);

    let l_man = find_layer("ir/manifest.json").ok_or("teleport_layer_missing")?;
    if l_man.sha256 != sha256_hex(&ir_manifest_bytes) {
        return Err("teleport_layer_sha_mismatch");
    }
    let l_evs = find_layer("ir/events.ndjson").ok_or("teleport_layer_missing")?;
    if l_evs.sha256 != sha256_hex(&payload.ir_events_ndjson) {
        return Err("teleport_layer_sha_mismatch");
    }
    for asset in &payload.assets {
        if !is_safe_bundle_asset_path(&asset.rel_path) {
            return Err("teleport_carry_path_forbidden");
        }
        scan_bytes_for_secrets(&asset.rel_path, &asset.bytes)?;
        let expected_path = format!("assets/{}", asset.rel_path.replace('\\', "/"));
        let desc = find_layer(&expected_path).ok_or("teleport_layer_missing")?;
        if desc.size != asset.bytes.len() || desc.sha256 != sha256_hex(&asset.bytes) {
            return Err("teleport_layer_sha_mismatch");
        }
    }
    Ok(())
}

/// Build a `TeleportPayload` from an already-persisted Canonical IR archive.
#[allow(clippy::too_many_arguments)]
pub fn build_payload_from_ir(
    bundle_id: String,
    source_node: String,
    clone_meta: BundleCloneMeta,
    zero_secret_manifest: ZeroSecretManifest,
    ir_manifest: CanonicalIrManifest,
    ir_events: &[IrEvent],
    assets: Vec<CarriedAsset>,
    created_epoch: i64,
) -> Result<TeleportPayload> {
    let ir_events_ndjson = IrStore::encode_events_ndjson(ir_events)?;
    Ok(TeleportPayload {
        manifest: TeleportManifest {
            schema_version: 1,
            media_type: BBTP_MANIFEST_MEDIA_TYPE.to_owned(),
            bundle_id,
            created_epoch,
            source_node,
            source_os: crate::platform::paths::host_os_name().to_owned(),
            target_kind: "clone_thread".to_owned(),
            fidelity: ir_manifest.fidelity,
            fidelity_notes: ir_manifest.fidelity_notes.clone(),
            clone_meta,
            zero_secret_manifest,
            layers: Vec::new(),
        },
        ir_manifest,
        ir_events_ndjson,
        assets,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon::ir::{IR_SCHEMA_VERSION, IrEventKind};
    use std::collections::BTreeMap;

    fn sample_payload(extra_text: &str) -> TeleportPayload {
        let evs = vec![IrEvent {
            seq: 1,
            event_id: "evt-1".to_owned(),
            epoch: 100,
            engine: "agy".to_owned(),
            session_id: Some("s1".to_owned()),
            kind: IrEventKind::UserMessage,
            text: extra_text.to_owned(),
            tool_name: None,
            args_digest: None,
            target_paths: Vec::new(),
            exit_ok: None,
            attachments: Vec::new(),
        }];
        let ir_manifest = CanonicalIrManifest {
            schema_version: IR_SCHEMA_VERSION,
            actor_id: "clone-lead-1".to_owned(),
            display_name: "Demo".to_owned(),
            owner_bot: "lead".to_owned(),
            trust_domain: "work".to_owned(),
            source_node: "node-a".to_owned(),
            source_engine: "agy".to_owned(),
            model: None,
            effort: None,
            transport: Some("persistent".to_owned()),
            cwd_logical: "${WORKSPACE_ROOT}".to_owned(),
            system_prompt_sha256: None,
            system_prompt_excerpt: Some("Stay concise.".to_owned()),
            initial_brief: Some("Build Teleport".to_owned()),
            hard_rules: Vec::new(),
            decisions: Vec::new(),
            open_tasks: Vec::new(),
            facts: Vec::new(),
            workspace_git: None,
            path_mappings: BTreeMap::new(),
            fidelity: FidelityLevel::L2SemanticIr,
            fidelity_notes: Vec::new(),
            lineage: Vec::new(),
            total_events: 1,
            total_turns: 1,
            tool_calls: 0,
            merged_from_prior_ir: false,
            stripped_handoff_envelopes: 0,
            updated_epoch: 100,
        };
        build_payload_from_ir(
            "tp-test-1".to_owned(),
            "node-a".to_owned(),
            BundleCloneMeta {
                clone_id: "clone-lead-1".to_owned(),
                owner_bot: "lead".to_owned(),
                name: "Demo".to_owned(),
                engine: "agy".to_owned(),
                model: None,
                effort: None,
                transport: Some("persistent".to_owned()),
                trust_domain: "work".to_owned(),
                sandbox: false,
                fencing_epoch: 1,
                initial_brief: Some("Build Teleport".to_owned()),
            },
            ZeroSecretManifest::default(),
            ir_manifest,
            &evs,
            vec![CarriedAsset {
                rel_path: "notes/sop.md".to_owned(),
                bytes: b"Follow checklist.".to_vec(),
            }],
            100,
        )
        .unwrap()
    }

    #[test]
    fn bbtp_roundtrip_hkdf_and_tamper_detection() {
        let mut payload = sample_payload("Hello across nodes!");
        let secret = b"0123456789abcdef0123456789abcdef";
        let (sealed, sha) =
            seal_bundle(&mut payload, BundleKdfMode::HkdfFederation, secret).unwrap();
        assert_eq!(sha, sha256_hex(&sealed));
        assert!(sealed.starts_with(BBTP_MAGIC));

        let opened = open_bundle(&sealed, Some(BundleKdfMode::HkdfFederation), secret).unwrap();
        assert_eq!(opened.manifest.bundle_id, "tp-test-1");
        assert_eq!(opened.assets.len(), 1);
        assert_eq!(opened.assets[0].rel_path, "notes/sop.md");

        // Wrong secret fails closed.
        assert_eq!(
            open_bundle(
                &sealed,
                Some(BundleKdfMode::HkdfFederation),
                b"wrong-secret-000000"
            )
            .err(),
            Some("teleport_bundle_decrypt_failed")
        );
        // Flip one ciphertext byte -> GCM tag rejects.
        let mut tampered = sealed.clone();
        let last = tampered.len() - 1;
        tampered[last] ^= 0x01;
        assert_eq!(
            open_bundle(&tampered, Some(BundleKdfMode::HkdfFederation), secret).err(),
            Some("teleport_bundle_decrypt_failed")
        );
    }

    #[test]
    fn bbtp_rejects_secret_assets_and_traversal() {
        let mut payload = sample_payload("hi");
        payload.assets.push(CarriedAsset {
            rel_path: "keys/leak.pem".to_owned(),
            bytes: b"dummy".to_vec(),
        });
        assert_eq!(
            seal_bundle(
                &mut payload,
                BundleKdfMode::HkdfFederation,
                b"0123456789abcdef0123"
            ),
            Err("teleport_secret_rejected")
        );
        let mut payload2 = sample_payload("hi");
        payload2.assets = vec![CarriedAsset {
            rel_path: "../evil.txt".to_owned(),
            bytes: b"safe".to_vec(),
        }];
        assert_eq!(
            seal_bundle(
                &mut payload2,
                BundleKdfMode::HkdfFederation,
                b"0123456789abcdef0123"
            ),
            Err("teleport_carry_path_forbidden")
        );
    }
}
