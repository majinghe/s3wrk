//! Object sizes and the registered-window size class.
//!
//! Windows follow the rustfs/cli pool: the next power of two that fits the
//! object, at least 1 MiB and at most 64 MiB. One request advertises the
//! object length, which always fits in that window. Larger objects are
//! rejected; this benchmark does not split them across UploadPart calls.

/// Smallest registered host window.
pub const MIN_WINDOW: u64 = 1024 * 1024;
/// Largest registered host window.
pub const MAX_WINDOW: u64 = 64 * 1024 * 1024;

/// Parse a warp-style size. Binary suffixes (`KiB`, `MiB`, `1M`) use 1024.
/// Decimal suffixes (`KB`, `MB`, `GB`) use 1000.
pub fn parse_size(raw: &str) -> Result<u64, String> {
    let text = raw.trim();
    if text.is_empty() {
        return Err("empty size".into());
    }
    let split = text
        .find(|c: char| c.is_ascii_alphabetic())
        .unwrap_or(text.len());
    let (number, suffix) = text.split_at(split);
    let number = number.trim();
    if number.is_empty() {
        return Err(format!("size {raw:?} has no number"));
    }
    let value: f64 = number
        .parse()
        .map_err(|_| format!("size {raw:?} is not a number"))?;
    if !value.is_finite() || value < 0.0 {
        return Err(format!("size {raw:?} is not a positive number"));
    }
    let unit = suffix.trim().to_ascii_lowercase();
    let mult: u64 = match unit.as_str() {
        "" | "b" => 1,
        "k" | "ki" | "kib" => 1024,
        "kb" => 1000,
        "m" | "mi" | "mib" => 1024 * 1024,
        "mb" => 1000 * 1000,
        "g" | "gi" | "gib" => 1024 * 1024 * 1024,
        "gb" => 1000 * 1000 * 1000,
        _ => return Err(format!("unknown size suffix {suffix:?}")),
    };
    let bytes = value * mult as f64;
    if bytes > u64::MAX as f64 {
        return Err(format!("size {raw:?} overflows"));
    }
    let bytes = bytes.round() as u64;
    if bytes == 0 {
        return Err("object size must be positive".into());
    }
    Ok(bytes)
}

/// Registered window that can hold `object_size` (already within the cap).
pub fn window_bytes(object_size: u64) -> u64 {
    let need = object_size.clamp(MIN_WINDOW, MAX_WINDOW);
    need.next_power_of_two().min(MAX_WINDOW)
}

pub fn check_object_size(size: u64) -> Result<(), String> {
    if size == 0 {
        return Err("object size must be positive".into());
    }
    if size > MAX_WINDOW {
        return Err(format!(
            "object size {size} bytes exceeds the 64 MiB registered host window; \
             s3wrk issues one RDMA buffer per object"
        ));
    }
    Ok(())
}

pub fn format_bytes(n: u64) -> String {
    const KIB: u64 = 1024;
    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * 1024 * 1024;
    if n >= GIB && n.is_multiple_of(GIB) {
        format!("{} GiB", n / GIB)
    } else if n >= MIB && n.is_multiple_of(MIB) {
        format!("{} MiB", n / MIB)
    } else if n >= KIB && n.is_multiple_of(KIB) {
        format!("{} KiB", n / KIB)
    } else {
        format!("{n} B")
    }
}

pub fn parse_duration(raw: &str) -> Result<std::time::Duration, String> {
    let text = raw.trim();
    if text.is_empty() {
        return Err("empty duration".into());
    }
    let split = text
        .find(|c: char| c.is_ascii_alphabetic())
        .unwrap_or(text.len());
    let (number, suffix) = text.split_at(split);
    let value: f64 = number
        .trim()
        .parse()
        .map_err(|_| format!("duration {raw:?} is not a number"))?;
    if !value.is_finite() || value < 0.0 {
        return Err(format!("duration {raw:?} must be non-negative"));
    }
    let unit = suffix.trim().to_ascii_lowercase();
    let secs = match unit.as_str() {
        "" | "s" | "sec" | "secs" | "second" | "seconds" => value,
        "ms" | "millis" | "millisecond" | "milliseconds" => value / 1000.0,
        "m" | "min" | "mins" | "minute" | "minutes" => value * 60.0,
        "h" | "hr" | "hour" | "hours" => value * 3600.0,
        _ => return Err(format!("unknown duration suffix {suffix:?}")),
    };
    Ok(std::time::Duration::from_secs_f64(secs))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_binary_and_decimal_sizes() {
        assert_eq!(parse_size("1MiB").unwrap(), 1024 * 1024);
        assert_eq!(parse_size("4MiB").unwrap(), 4 * 1024 * 1024);
        assert_eq!(parse_size("64MiB").unwrap(), 64 * 1024 * 1024);
        assert_eq!(parse_size("4mib").unwrap(), 4 * 1024 * 1024);
        assert_eq!(parse_size("1M").unwrap(), 1024 * 1024);
        assert_eq!(parse_size("1KiB").unwrap(), 1024);
        assert_eq!(parse_size("1KB").unwrap(), 1000);
        assert_eq!(parse_size("1MB").unwrap(), 1_000_000);
        assert_eq!(parse_size("4096").unwrap(), 4096);
        assert_eq!(parse_size("1.5KiB").unwrap(), 1536);
        assert!(parse_size("0").is_err());
        assert!(parse_size("MiB").is_err());
        assert!(parse_size("4XB").is_err());
    }

    #[test]
    fn windows_are_power_of_two_between_1_and_64_mib() {
        assert_eq!(window_bytes(1), MIN_WINDOW);
        assert_eq!(window_bytes(MIN_WINDOW), MIN_WINDOW);
        assert_eq!(window_bytes(3 * MIN_WINDOW), 4 * MIN_WINDOW);
        assert_eq!(window_bytes(4 * MIN_WINDOW), 4 * MIN_WINDOW);
        assert_eq!(window_bytes(50 * MIN_WINDOW), MAX_WINDOW);
        assert_eq!(window_bytes(MAX_WINDOW), MAX_WINDOW);
    }

    #[test]
    fn rejects_objects_larger_than_one_window() {
        assert!(check_object_size(MAX_WINDOW).is_ok());
        assert!(check_object_size(MAX_WINDOW + 1).is_err());
        assert!(check_object_size(0).is_err());
    }

    #[test]
    fn parses_durations() {
        assert_eq!(parse_duration("30s").unwrap().as_secs(), 30);
        assert_eq!(parse_duration("1m").unwrap().as_secs(), 60);
        assert_eq!(parse_duration("1h").unwrap().as_secs(), 3600);
        assert_eq!(parse_duration("500ms").unwrap().as_millis(), 500);
        assert_eq!(parse_duration("60").unwrap().as_secs(), 60);
        assert!(parse_duration("abc").is_err());
    }

    #[test]
    fn formats_exact_binary_units() {
        assert_eq!(format_bytes(4 * 1024 * 1024), "4 MiB");
        assert_eq!(format_bytes(1536), "1536 B");
    }
}
