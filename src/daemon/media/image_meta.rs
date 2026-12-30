//! Zero-dependency pure-Rust image header inspection and heavy-image tagging.
use crate::lane_runtime::AttachmentMeta;
use std::{fs::File, io::Read, path::Path};

const MAX_HEADER_READ_BYTES: usize = 65_536;
const HEAVY_IMAGE_MIN_BATCH: usize = 3;
const HEAVY_IMAGE_MAX_DIM: u32 = 2_000;
const HEAVY_IMAGE_MAX_BYTES: u64 = 1_048_576;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ImageDimensions {
    pub width: u32,
    pub height: u32,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ImageAttachmentInfo {
    pub dimensions: Option<ImageDimensions>,
    pub heavy: bool,
}

fn read_be_u16(b: &[u8], off: usize) -> Option<u16> {
    let s = b.get(off..off + 2)?;
    Some(u16::from_be_bytes([s[0], s[1]]))
}

fn read_be_u32(b: &[u8], off: usize) -> Option<u32> {
    let s = b.get(off..off + 4)?;
    Some(u32::from_be_bytes([s[0], s[1], s[2], s[3]]))
}

fn read_le_u16(b: &[u8], off: usize) -> Option<u16> {
    let s = b.get(off..off + 2)?;
    Some(u16::from_le_bytes([s[0], s[1]]))
}

fn read_le_u24(b: &[u8], off: usize) -> Option<u32> {
    let s = b.get(off..off + 3)?;
    Some(u32::from_le_bytes([s[0], s[1], s[2], 0]))
}

fn read_le_u32(b: &[u8], off: usize) -> Option<u32> {
    let s = b.get(off..off + 4)?;
    Some(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

fn valid_dims(width: u32, height: u32) -> Option<ImageDimensions> {
    (width > 0 && height > 0).then_some(ImageDimensions { width, height })
}

fn parse_png(bytes: &[u8]) -> Option<ImageDimensions> {
    const SIG: &[u8; 8] = b"\x89PNG\r\n\x1a\n";
    if bytes.len() < 24 || &bytes[0..8] != SIG || &bytes[12..16] != b"IHDR" {
        return None;
    }
    valid_dims(read_be_u32(bytes, 16)?, read_be_u32(bytes, 20)?)
}

fn parse_gif(bytes: &[u8]) -> Option<ImageDimensions> {
    if bytes.len() < 10 {
        return None;
    }
    let hdr = &bytes[0..6];
    if hdr != b"GIF87a" && hdr != b"GIF89a" {
        return None;
    }
    valid_dims(
        u32::from(read_le_u16(bytes, 6)?),
        u32::from(read_le_u16(bytes, 8)?),
    )
}

fn parse_webp(bytes: &[u8]) -> Option<ImageDimensions> {
    if bytes.len() < 16 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WEBP" {
        return None;
    }
    let mut off = 12usize;
    while off + 8 <= bytes.len() {
        let chunk_id = &bytes[off..off + 4];
        let chunk_size = read_le_u32(bytes, off + 4)? as usize;
        let data = bytes.get(off + 8..)?;
        match chunk_id {
            b"VP8X" if data.len() >= 10 => {
                let w = read_le_u24(data, 4)?.checked_add(1)?;
                let h = read_le_u24(data, 7)?.checked_add(1)?;
                return valid_dims(w, h);
            }
            b"VP8L" if data.len() >= 5 && data[0] == 0x2f => {
                let bits = read_le_u32(data, 1)?;
                let w = (bits & 0x3fff) + 1;
                let h = ((bits >> 14) & 0x3fff) + 1;
                return valid_dims(w, h);
            }
            b"VP8 " if data.len() >= 10 && data[3..6] == [0x9d, 0x01, 0x2a] => {
                let w = u32::from(read_le_u16(data, 6)? & 0x3fff);
                let h = u32::from(read_le_u16(data, 8)? & 0x3fff);
                return valid_dims(w, h);
            }
            _ => {
                let padded = chunk_size.checked_add(chunk_size & 1)?;
                off = off.checked_add(8)?.checked_add(padded)?;
            }
        }
    }
    None
}

fn is_jpeg_sof_marker(m: u8) -> bool {
    matches!(
        m,
        0xC0..=0xC3 | 0xC5..=0xC7 | 0xC9..=0xCB | 0xCD..=0xCF
    )
}

fn parse_jpeg(bytes: &[u8]) -> Option<ImageDimensions> {
    if bytes.len() < 4 || bytes[0] != 0xFF || bytes[1] != 0xD8 {
        return None;
    }
    let mut off = 2usize;
    while off < bytes.len() {
        while off < bytes.len() && bytes[off] != 0xFF {
            off += 1;
        }
        while off < bytes.len() && bytes[off] == 0xFF {
            off += 1;
        }
        let marker = *bytes.get(off)?;
        off += 1;
        if marker == 0xD9 || marker == 0xDA {
            return None;
        }
        if matches!(marker, 0x01 | 0xD0..=0xD7) {
            continue;
        }
        let seg_len = usize::from(read_be_u16(bytes, off)?);
        if seg_len < 2 {
            return None;
        }
        if is_jpeg_sof_marker(marker) {
            if bytes.len() < off + 7 {
                return None;
            }
            let h = u32::from(read_be_u16(bytes, off + 3)?);
            let w = u32::from(read_be_u16(bytes, off + 5)?);
            return valid_dims(w, h);
        }
        off = off.checked_add(seg_len)?;
    }
    None
}

/// Parse pixel dimensions from PNG, JPEG, WebP (`VP8 `, `VP8L`, `VP8X`), or GIF headers.
pub fn parse_image_dimensions(bytes: &[u8]) -> Option<ImageDimensions> {
    parse_png(bytes)
        .or_else(|| parse_jpeg(bytes))
        .or_else(|| parse_webp(bytes))
        .or_else(|| parse_gif(bytes))
}

pub fn is_heic_image(meta: &AttachmentMeta) -> bool {
    let ct_match = meta.content_type.as_deref().is_some_and(|ct| {
        let base = ct
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        matches!(base.as_str(), "image/heic" | "image/heif")
    });
    let lower = meta.filename.to_ascii_lowercase();
    ct_match || lower.ends_with(".heic") || lower.ends_with(".heif")
}

/// Read at most 64 KiB from `path` to parse dimensions and compute the `[heavy_image]` marker.
pub fn inspect_image_file(
    path: &Path,
    meta: &AttachmentMeta,
    total_images_in_turn: usize,
) -> ImageAttachmentInfo {
    let dimensions = File::open(path).ok().and_then(|file| {
        let mut buf = Vec::with_capacity(1024);
        let _ = file
            .take(MAX_HEADER_READ_BYTES as u64)
            .read_to_end(&mut buf);
        parse_image_dimensions(&buf)
    });
    let heavy = total_images_in_turn >= HEAVY_IMAGE_MIN_BATCH
        || meta.size > HEAVY_IMAGE_MAX_BYTES
        || dimensions.is_some_and(|d| d.width.max(d.height) > HEAVY_IMAGE_MAX_DIM)
        || is_heic_image(meta);
    ImageAttachmentInfo { dimensions, heavy }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, num::NonZeroU64 as Id};

    fn mk_meta(name: &str, ct: &str, size: u64) -> AttachmentMeta {
        AttachmentMeta {
            id: Id::new(1).unwrap(),
            filename: name.to_owned(),
            content_type: Some(ct.to_owned()),
            size,
            url: "https://cdn.discordapp.com/attachments/1/2/x".to_owned(),
            duration_secs: None,
            is_voice_message: false,
        }
    }

    fn png_bytes(w: u32, h: u32) -> Vec<u8> {
        let mut b = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR".to_vec();
        b.extend_from_slice(&w.to_be_bytes());
        b.extend_from_slice(&h.to_be_bytes());
        b.extend_from_slice(&[8, 6, 0, 0, 0]);
        b
    }

    fn gif_bytes(w: u16, h: u16) -> Vec<u8> {
        let mut b = b"GIF89a".to_vec();
        b.extend_from_slice(&w.to_le_bytes());
        b.extend_from_slice(&h.to_le_bytes());
        b
    }

    fn jpeg_bytes(w: u16, h: u16) -> Vec<u8> {
        let mut b = vec![0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x04, 0xAA, 0xBB];
        b.extend_from_slice(&[0xFF, 0xC0, 0x00, 0x0B, 0x08]);
        b.extend_from_slice(&h.to_be_bytes());
        b.extend_from_slice(&w.to_be_bytes());
        b.extend_from_slice(&[0x03, 0x01, 0x11, 0x00, 0xFF, 0xD9]);
        b
    }

    fn webp_vp8_bytes(w: u16, h: u16) -> Vec<u8> {
        let mut b = b"RIFF\x1a\x00\x00\x00WEBPVP8 \x0a\x00\x00\x00".to_vec();
        b.extend_from_slice(&[0x00, 0x00, 0x00, 0x9d, 0x01, 0x2a]);
        b.extend_from_slice(&w.to_le_bytes());
        b.extend_from_slice(&h.to_le_bytes());
        b
    }

    fn webp_vp8l_bytes(w: u32, h: u32) -> Vec<u8> {
        let bits = (w - 1) | ((h - 1) << 14);
        let mut b = b"RIFF\x14\x00\x00\x00WEBPVP8L\x05\x00\x00\x00\x2f".to_vec();
        b.extend_from_slice(&bits.to_le_bytes());
        b
    }

    fn webp_vp8x_bytes(w: u32, h: u32) -> Vec<u8> {
        let wb = (w - 1).to_le_bytes();
        let hb = (h - 1).to_le_bytes();
        let mut b = b"RIFF\x1e\x00\x00\x00WEBPVP8X\x0a\x00\x00\x00\x00\x00\x00\x00".to_vec();
        b.extend_from_slice(&wb[..3]);
        b.extend_from_slice(&hb[..3]);
        b
    }

    #[test]
    fn parses_png_jpeg_webp_and_gif_headers_and_rejects_corrupt() {
        assert_eq!(
            parse_image_dimensions(&png_bytes(1920, 1080)),
            Some(ImageDimensions {
                width: 1920,
                height: 1080
            })
        );
        assert_eq!(
            parse_image_dimensions(&jpeg_bytes(4032, 3024)),
            Some(ImageDimensions {
                width: 4032,
                height: 3024
            })
        );
        assert_eq!(
            parse_image_dimensions(&gif_bytes(320, 240)),
            Some(ImageDimensions {
                width: 320,
                height: 240
            })
        );
        assert_eq!(
            parse_image_dimensions(&webp_vp8_bytes(800, 600)),
            Some(ImageDimensions {
                width: 800,
                height: 600
            })
        );
        assert_eq!(
            parse_image_dimensions(&webp_vp8l_bytes(1024, 768)),
            Some(ImageDimensions {
                width: 1024,
                height: 768
            })
        );
        assert_eq!(
            parse_image_dimensions(&webp_vp8x_bytes(2560, 1440)),
            Some(ImageDimensions {
                width: 2560,
                height: 1440
            })
        );
        assert_eq!(parse_image_dimensions(b""), None);
        assert_eq!(parse_image_dimensions(b"not an image"), None);
        assert_eq!(parse_image_dimensions(&png_bytes(0, 100)), None);
        assert_eq!(parse_image_dimensions(&[0xFF, 0xD8, 0xFF, 0xD9]), None);
    }

    #[test]
    fn inspect_image_file_flags_all_heavy_thresholds() {
        let dir = std::env::temp_dir().join(format!(
            "batonbird-img-meta-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let small = dir.join("small.png");
        fs::write(&small, png_bytes(800, 600)).unwrap();
        let hi_res = dir.join("hires.jpg");
        fs::write(&hi_res, jpeg_bytes(2048, 1536)).unwrap();

        // Small single screenshot -> not heavy.
        let i1 = inspect_image_file(&small, &mk_meta("small.png", "image/png", 50_000), 1);
        assert_eq!(
            i1.dimensions,
            Some(ImageDimensions {
                width: 800,
                height: 600
            })
        );
        assert!(!i1.heavy);

        // Batch >= 3 -> heavy.
        assert!(inspect_image_file(&small, &mk_meta("small.png", "image/png", 50_000), 3).heavy);
        // Size > 1 MiB -> heavy.
        assert!(inspect_image_file(&small, &mk_meta("small.png", "image/png", 1_048_577), 1).heavy);
        // Dimension > 2000px -> heavy.
        assert!(inspect_image_file(&hi_res, &mk_meta("hires.jpg", "image/jpeg", 200_000), 1).heavy);
        // HEIC/HEIF -> heavy even when small and unparsed.
        let heic = dir.join("photo.heic");
        fs::write(&heic, b"heic").unwrap();
        assert!(inspect_image_file(&heic, &mk_meta("photo.heic", "image/heic", 100_000), 1).heavy);
        let _ = fs::remove_dir_all(&dir);
    }
}
