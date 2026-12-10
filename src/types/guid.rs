//! 128-bit identifiers for sessions and checkpoint tokens (FASTER `Guid`).
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Guid(pub u128);

fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

impl Guid {
    /// Unique within the process and, with high probability, across processes.
    pub fn new() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64);
        let local = 0u8;
        let seed = nanos
            ^ ((std::process::id() as u64) << 32)
            ^ (&local as *const u8 as u64).rotate_left(17);
        let count = COUNTER.fetch_add(1, Ordering::Relaxed);
        let high = mix(seed ^ mix(count));
        let low = mix(high ^ count.rotate_left(29) ^ nanos);
        Self(((high as u128) << 64) | low as u128)
    }

    pub const fn is_null(&self) -> bool {
        self.0 == 0
    }

    /// Encodes into RFC 4122 big-endian 16-byte octets (matching Linux/POSIX
    /// C++ FASTER `uuid_t` in `cc/src/core/guid.h`).
    #[inline]
    pub const fn to_rfc4122_bytes(&self) -> [u8; 16] {
        self.0.to_be_bytes()
    }

    /// Decodes from RFC 4122 big-endian 16-byte octets (`uuid_t`).
    #[inline]
    pub const fn from_rfc4122_bytes(bytes: [u8; 16]) -> Self {
        Self(u128::from_be_bytes(bytes))
    }

    /// Encodes into Win32 `GUID` mixed-endian 16-byte layout (`Data1` u32 LE,
    /// `Data2` u16 LE, `Data3` u16 LE, `Data4` 8-byte BE; matching Windows
    /// C++ FASTER `GUID` in `cc/src/core/guid.h`).
    #[inline]
    pub const fn to_win32_guid_bytes(&self) -> [u8; 16] {
        let be = self.0.to_be_bytes();
        [
            be[3], be[2], be[1], be[0], // Data1 LE
            be[5], be[4], // Data2 LE
            be[7], be[6], // Data3 LE
            be[8], be[9], be[10], be[11], be[12], be[13], be[14], be[15], // Data4 BE
        ]
    }

    /// Decodes from Win32 `GUID` mixed-endian 16-byte layout.
    #[inline]
    pub const fn from_win32_guid_bytes(bytes: [u8; 16]) -> Self {
        let be = [
            bytes[3], bytes[2], bytes[1], bytes[0], bytes[5], bytes[4], bytes[7], bytes[6],
            bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
        ];
        Self(u128::from_be_bytes(be))
    }

    /// Encodes using the current platform's native C++ FASTER `Guid` binary ABI.
    #[inline]
    pub const fn to_cpp_bytes(&self) -> [u8; 16] {
        #[cfg(windows)]
        {
            self.to_win32_guid_bytes()
        }
        #[cfg(not(windows))]
        {
            self.to_rfc4122_bytes()
        }
    }

    /// Decodes using the current platform's native C++ FASTER `Guid` binary ABI.
    #[inline]
    pub const fn from_cpp_bytes(bytes: [u8; 16]) -> Self {
        #[cfg(windows)]
        {
            Self::from_win32_guid_bytes(bytes)
        }
        #[cfg(not(windows))]
        {
            Self::from_rfc4122_bytes(bytes)
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        let hex: String = text.chars().filter(|c| *c != '-').collect();
        (hex.len() == 32).then(|| u128::from_str_radix(&hex, 16).ok().map(Self))?
    }
}

impl fmt::Display for Guid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let v = self.0;
        write!(
            f,
            "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
            (v >> 96) as u32,
            (v >> 80) as u16,
            (v >> 64) as u16,
            (v >> 48) as u16,
            v & 0xffff_ffff_ffff
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinct_and_round_trips() {
        let ids: std::collections::HashSet<_> = (0..10_000).map(|_| Guid::new()).collect();
        assert_eq!(ids.len(), 10_000);
        let id = Guid::new();
        assert_eq!(Guid::parse(&id.to_string()), Some(id));
        assert_eq!(Guid::parse("not-a-guid"), None);

        let fixed = Guid::parse("00112233-4455-6677-8899-aabbccddeeff").unwrap();
        assert_eq!(
            fixed.to_rfc4122_bytes(),
            [
                0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
                0xee, 0xff
            ]
        );
        assert_eq!(Guid::from_rfc4122_bytes(fixed.to_rfc4122_bytes()), fixed);
        assert_eq!(
            fixed.to_win32_guid_bytes(),
            [
                0x33, 0x22, 0x11, 0x00, 0x55, 0x44, 0x77, 0x66, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
                0xee, 0xff
            ]
        );
        assert_eq!(
            Guid::from_win32_guid_bytes(fixed.to_win32_guid_bytes()),
            fixed
        );
        assert_eq!(Guid::from_cpp_bytes(fixed.to_cpp_bytes()), fixed);
    }
}
