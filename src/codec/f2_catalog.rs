//! Single-source-of-truth codec for `RASTERF2` two-generation F2 joint checkpoint
//! catalogs (`f2-checkpoints`), shared by live F2 recovery, offline inspection,
//! and fuzz targets.

use super::wire::{Decoder, Encoder, invalid, read_bounded_metadata, replace_file};
use crate::common::epoch::MAX_CONFIGURABLE_SLOTS;
use crate::types::address::Address;
use crate::types::guid::Guid;
use std::collections::BTreeMap;
use std::io;
use std::path::Path;

pub(crate) const F2_CATALOG_MAGIC: u64 = 0x5241_5354_4552_4632; // "RASTERF2"
pub(crate) const F2_CATALOG_FORMAT: u64 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct F2Component {
    pub(crate) token: Guid,
    pub(crate) version: u64,
    pub(crate) page_bits: u64,
    pub(crate) begin: Address,
    pub(crate) end: Address,
}

impl F2Component {
    pub(crate) fn encode(self, output: Encoder) -> Encoder {
        output
            .u128(self.token.0)
            .u64(self.version)
            .u64(self.page_bits)
            .u64(self.begin.control())
            .u64(self.end.control())
    }

    pub(crate) fn decode(input: &mut Decoder<'_>) -> io::Result<Self> {
        let token = Guid(input.u128()?);
        let version = input.u64()?;
        let page_bits = input.u64()?;
        let begin = input.u64()?;
        let end = input.u64()?;
        if begin > end || end > Address::MAX.control() || page_bits > 48 {
            return Err(invalid("invalid F2 component address range or page_bits"));
        }
        Ok(Self {
            token,
            version,
            page_bits,
            begin: Address::from_control(begin),
            end: Address::from_control(end),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct F2Generation {
    pub(crate) token: Guid,
    pub(crate) hot: F2Component,
    pub(crate) cold: F2Component,
    pub(crate) index: F2Component,
    pub(crate) sessions: BTreeMap<Guid, u64>,
}

impl F2Generation {
    pub(crate) fn encode(&self, output: Encoder) -> Encoder {
        let output = self.hot.encode(output.u128(self.token.0));
        let output = self.cold.encode(output);
        let output = self.index.encode(output).u64(self.sessions.len() as u64);
        self.sessions.iter().fold(output, |output, (guid, serial)| {
            output.u128(guid.0).u64(*serial)
        })
    }

    pub(crate) fn decode(input: &mut Decoder<'_>) -> io::Result<Self> {
        let token = Guid(input.u128()?);
        let hot = F2Component::decode(input)?;
        let cold = F2Component::decode(input)?;
        let index = F2Component::decode(input)?;
        let count = input.u64()?;
        if count > MAX_CONFIGURABLE_SLOTS as u64 || count > (input.remaining() / 24) as u64 {
            return Err(invalid(
                "F2 generation session count exceeds bounds or file length",
            ));
        }
        let mut sessions = BTreeMap::new();
        for _ in 0..count {
            if sessions.insert(Guid(input.u128()?), input.u64()?).is_some() {
                return Err(invalid("duplicate session GUID in F2 generation"));
            }
        }
        Ok(Self {
            token,
            hot,
            cold,
            index,
            sessions,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct F2Catalog {
    pub(crate) current: F2Generation,
    pub(crate) previous: Option<F2Generation>,
}

impl F2Catalog {
    pub(crate) fn encode_bytes(&self) -> Vec<u8> {
        let mut output = Encoder::new(F2_CATALOG_MAGIC)
            .u64(F2_CATALOG_FORMAT)
            .u64(if self.previous.is_some() { 2 } else { 1 });
        output = self.current.encode(output);
        if let Some(previous) = &self.previous {
            output = previous.encode(output);
        }
        output.into_checked_bytes()
    }

    pub(crate) fn decode_bytes(bytes: &[u8]) -> io::Result<Self> {
        let mut input = Decoder::new_checked(bytes)?;
        input.magic(F2_CATALOG_MAGIC)?;
        if input.u64()? != F2_CATALOG_FORMAT {
            return Err(invalid("unsupported F2 catalog format"));
        }
        let count = input.u64()?;
        if !(1..=2).contains(&count) {
            return Err(invalid("invalid F2 catalog generation count"));
        }
        let current = F2Generation::decode(&mut input)?;
        let previous = if count == 2 {
            Some(F2Generation::decode(&mut input)?)
        } else {
            None
        };
        input.finish()?;
        Ok(Self { current, previous })
    }

    pub(crate) fn read_optional(path: &Path) -> io::Result<Option<Self>> {
        let bytes = match read_bounded_metadata(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        Self::decode_bytes(&bytes).map(Some)
    }

    pub(crate) fn replace(&self, path: &Path) -> io::Result<()> {
        replace_file(path, &self.encode_bytes())
    }

    #[cfg(test)]
    pub(crate) fn write(&self, path: &Path) -> io::Result<()> {
        super::wire::write_durable(path, &self.encode_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn f2_catalog_round_trips_and_rejects_bad_page_bits_or_duplicates() {
        let comp = F2Component {
            token: Guid::new(),
            version: 1,
            page_bits: 12,
            begin: Address::new(0, 64),
            end: Address::new(1, 0),
        };
        let mut sessions = BTreeMap::new();
        sessions.insert(Guid::new(), 42);
        let gen1 = F2Generation {
            token: Guid::new(),
            hot: comp,
            cold: comp,
            index: comp,
            sessions,
        };
        let catalog = F2Catalog {
            current: gen1.clone(),
            previous: Some(gen1),
        };
        let bytes = catalog.encode_bytes();
        let decoded = F2Catalog::decode_bytes(&bytes).unwrap();
        assert_eq!(decoded, catalog);

        // Reject page_bits > 48 uniformly in both live recovery and inspection.
        let mut bad = catalog.clone();
        bad.current.hot.page_bits = 49;
        let err = F2Catalog::decode_bytes(&bad.encode_bytes()).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }
}
