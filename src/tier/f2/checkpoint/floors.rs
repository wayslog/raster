//! Retained and in-flight checkpoint log-truncation floors across the three F2 logs.

use crate::codec::{F2Catalog as Catalog, F2Generation};
use crate::types::address::Address;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RetainedFloor {
    pub(crate) hot: Address,
    pub(crate) cold: Address,
    pub(crate) index: Address,
}

impl RetainedFloor {
    pub(crate) fn from_catalog(catalog: &Catalog) -> Self {
        let begin = |generation: &F2Generation| Self {
            hot: generation.hot.begin,
            cold: generation.cold.begin,
            index: generation.index.begin,
        };
        let current = begin(&catalog.current);
        catalog
            .previous
            .as_ref()
            .map_or(current, |prev| current.min(begin(prev)))
    }

    pub(super) fn min(self, other: Self) -> Self {
        Self {
            hot: self.hot.min(other.hot),
            cold: self.cold.min(other.cold),
            index: self.index.min(other.index),
        }
    }

    pub(crate) fn as_array(self) -> [Address; 3] {
        [self.hot, self.cold, self.index]
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct FloorState {
    pub(crate) retained: Option<RetainedFloor>,
    pub(crate) in_flight: [Address; 3],
}

impl Default for FloorState {
    fn default() -> Self {
        Self {
            retained: None,
            in_flight: [Address::MAX; 3],
        }
    }
}

impl FloorState {
    pub(crate) fn effective(&self) -> [Address; 3] {
        let retained = self
            .retained
            .map_or([Address::MAX; 3], RetainedFloor::as_array);
        [
            retained[0].min(self.in_flight[0]),
            retained[1].min(self.in_flight[1]),
            retained[2].min(self.in_flight[2]),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::F2Component;
    use crate::types::guid::Guid;
    use std::collections::BTreeMap;

    fn comp(begin_page: u64) -> F2Component {
        F2Component {
            token: Guid::new(),
            version: 1,
            page_bits: 12,
            begin: Address::new(begin_page, 64),
            end: Address::new(begin_page + 1, 64),
        }
    }

    fn generation(hot: u64, cold: u64, idx: u64) -> F2Generation {
        F2Generation {
            token: Guid::new(),
            hot: comp(hot),
            cold: comp(cold),
            index: comp(idx),
            sessions: BTreeMap::new(),
        }
    }

    #[test]
    fn retained_and_in_flight_floors_take_elementwise_minimum() {
        let default_state = FloorState::default();
        assert_eq!(default_state.effective(), [Address::MAX; 3]);

        let single = Catalog {
            current: generation(5, 8, 3),
            previous: None,
        };
        assert_eq!(
            RetainedFloor::from_catalog(&single).as_array(),
            [
                Address::new(5, 64),
                Address::new(8, 64),
                Address::new(3, 64)
            ]
        );

        let two_gen = Catalog {
            current: generation(10, 4, 7),
            previous: Some(generation(5, 9, 2)),
        };
        let retained = RetainedFloor::from_catalog(&two_gen);
        assert_eq!(
            retained.as_array(),
            [
                Address::new(5, 64),
                Address::new(4, 64),
                Address::new(2, 64)
            ]
        );

        let state = FloorState {
            retained: Some(retained),
            in_flight: [Address::new(6, 0), Address::new(3, 0), Address::MAX],
        };
        assert_eq!(
            state.effective(),
            [Address::new(5, 64), Address::new(3, 0), Address::new(2, 64)]
        );
    }
}
