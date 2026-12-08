//! Retained and in-flight checkpoint log-truncation floors across the three F2 logs.

use crate::codec::F2Catalog as Catalog;
use crate::types::address::Address;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RetainedFloor {
    pub(crate) hot: Address,
    pub(crate) cold: Address,
    pub(crate) index: Address,
}

impl RetainedFloor {
    pub(crate) fn from_catalog(catalog: &Catalog) -> Self {
        let current = &catalog.current;
        let previous = catalog.previous.as_ref().unwrap_or(current);
        Self {
            hot: current.hot.begin.min(previous.hot.begin),
            cold: current.cold.begin.min(previous.cold.begin),
            index: current.index.begin.min(previous.index.begin),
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
