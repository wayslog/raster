//! Two-phase checkpointing, pruning, and recovery for [`ColdStore`], using
//! C++ FASTER's shared-token convention (`<cold_root>/{index,cpr}-checkpoints/<T>`
//! paired directly with `<cold_root>/cold-index/{index,cpr}-checkpoints/<T>`).

use super::super::cold_index::{ColdIndexOutcome, ColdIndexUpdate};
use super::ColdStore;
use crate::codec::read_cold_index_token;
use crate::store::Status;
use crate::store::checkpoint_dirs::CheckpointDirs;
use crate::store::cpr::ExtraSessions;
use crate::store::recovery::RecoveryInfo;
use crate::types::guid::Guid;
use crate::types::kv::{Key, Value};
use std::cell::Cell;
use std::io;
use std::rc::Rc;
use std::sync::{Arc, Mutex, PoisonError};

#[derive(Default)]
pub(super) struct InFlightColdCheckpoint {
    pub(super) index_token: Option<Guid>,
    pub(super) data_token: Option<Guid>,
    pub(super) index_driver_guid: Option<Guid>,
    pub(super) data_driver_guid: Option<Guid>,
}

impl<K: Key, V: Value> ColdStore<K, V> {
    /// Resolves the `ColdIndex` checkpoint token paired with `data_token`.
    ///
    /// By default (matching C++ FASTER `ColdIndex::Checkpoint`), both the cold
    /// data store and `ColdIndex` share the identical `data_token` without
    /// writing any extra files into `index-checkpoints/<data_token>/`. If an
    /// explicit `cold-index-token` override file exists (used in synthetic
    /// staggered-cut replay tests), it is decoded and verified.
    pub(crate) fn paired_index_token(&self, data_token: Guid) -> Result<Guid, Status> {
        let dirs = self
            .data
            .checkpoint_dirs()
            .expect("cold data checkpoint directories");
        let override_path = dirs.index(data_token).join("cold-index-token");
        match std::fs::metadata(&override_path) {
            Ok(_) => {
                return read_cold_index_token(&override_path).map_err(|err| match err.kind() {
                    std::io::ErrorKind::InvalidData
                    | std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::IsADirectory
                    | std::io::ErrorKind::NotADirectory => Status::Corruption,
                    std::io::ErrorKind::NotFound => Status::NotFound,
                    _ => Status::IoError,
                });
            }
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                ) => {}
            Err(_) => return Err(Status::IoError),
        }
        let ci_dirs = self.index.checkpoint_dirs();
        for dir in [ci_dirs.index(data_token), ci_dirs.log(data_token)] {
            match std::fs::metadata(&dir) {
                Ok(meta) if meta.is_dir() => {}
                Ok(_) => return Err(Status::Corruption),
                Err(err)
                    if matches!(
                        err.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                    ) =>
                {
                    return Err(Status::Corruption);
                }
                Err(_) => return Err(Status::IoError),
            }
        }
        Ok(data_token)
    }

    /// Checkpoints the cold index and data log at a drained session boundary
    /// under one shared `Guid` token (matching C++ `ColdStore`).
    pub fn checkpoint(&mut self) -> Result<Guid, Status> {
        self.checkpoint_with_token(None, Vec::new())
    }

    pub(crate) fn checkpoint_with_token(
        &self,
        explicit_token: Option<Guid>,
        extra_sessions: Vec<(Guid, u64)>,
    ) -> Result<Guid, Status> {
        let shared_token = match explicit_token.filter(|t| !t.is_null()) {
            Some(tok) => tok,
            None => Guid::new(),
        };
        let mut session = self.try_start_session().ok_or(Status::Aborted)?;
        let driver_guid = session.guid();

        let index_status = Arc::new(Mutex::new(Status::Pending));
        let completion = index_status.clone();
        let index_token = self
            .index
            .start_checkpoint_with_token(
                Some(shared_token),
                Some(driver_guid),
                Vec::new(),
                None,
                Some(Arc::new(move |status, _| {
                    *completion.lock().unwrap_or_else(PoisonError::into_inner) = status;
                })),
            )
            .ok_or(Status::IoError)?;
        session.complete_pending(true);
        let status = *index_status.lock().unwrap_or_else(PoisonError::into_inner);
        if status != Status::Ok {
            self.index.checkpoint_dirs().remove(index_token);
            return Err(status);
        }

        let data_status = Arc::new(Mutex::new(Status::Pending));
        let completion = data_status.clone();
        let Some(data_token) = self.data.start_checkpoint_with_token(
            Some(shared_token),
            Some(driver_guid),
            extra_sessions,
            None,
            Some(Arc::new(move |status, _| {
                *completion.lock().unwrap_or_else(PoisonError::into_inner) = status;
            })),
        ) else {
            self.index.checkpoint_dirs().remove(index_token);
            return Err(Status::IoError);
        };
        session.complete_pending(true);
        let status = *data_status.lock().unwrap_or_else(PoisonError::into_inner);
        if status != Status::Ok {
            if let Some(dirs) = self.data.checkpoint_dirs() {
                dirs.remove(data_token);
            }
            self.index.checkpoint_dirs().remove(index_token);
            return Err(status);
        }
        if self.data.checkpoint_dirs().is_none() {
            self.index.checkpoint_dirs().remove(index_token);
            return Err(Status::IoError);
        }
        Ok(data_token)
    }

    /// Prunes retired cold data and cold index checkpoint directories, keeping
    /// every data token in `keep_data_tokens`, its paired cold-index token, and
    /// any currently in-flight checkpoint.
    pub fn prune_checkpoints_except(&self, keep_data_tokens: &[Guid]) -> io::Result<usize> {
        let Some(data_dirs) = self.data.checkpoint_dirs() else {
            return Ok(0);
        };
        let in_flight = self
            .in_flight_ckpt
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut keep_data = Vec::with_capacity(keep_data_tokens.len() + 1);
        keep_data.extend_from_slice(keep_data_tokens);
        if let Some(tok) = in_flight.data_token {
            keep_data.push(tok);
        }
        let mut keep_index = Vec::with_capacity(keep_data_tokens.len() + 1);
        if let Some(tok) = in_flight.index_token {
            keep_index.push(tok);
        }
        let ci_dirs = self.index.checkpoint_dirs();
        for &tok in keep_data_tokens {
            if in_flight.data_token == Some(tok) {
                continue;
            }
            let index_dir = data_dirs.index(tok);
            if !index_dir.is_dir() && !data_dirs.log(tok).is_dir() {
                continue;
            }
            let override_path = index_dir.join("cold-index-token");
            let paired = if override_path.exists() {
                read_cold_index_token(&override_path).map_err(|err| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("cannot resolve paired cold-index-token for {tok}: {err}"),
                    )
                })?
            } else if ci_dirs.index(tok).is_dir() && ci_dirs.log(tok).is_dir() {
                tok
            } else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("missing paired cold-index checkpoint directories for {tok}"),
                ));
            };
            keep_index.push(paired);
        }
        let data_pruned = self.data.prune_checkpoints_except(&keep_data)?;
        let index_pruned = self.index.prune_checkpoints_except(&keep_index)?;
        Ok(data_pruned + index_pruned)
    }

    /// Concurrently checkpoints the cold index and cold data log under one
    /// shared `Guid` token while active user sessions continue reading and refreshing.
    #[cfg(test)]
    pub(crate) fn checkpoint_concurrent(&self) -> Result<(Guid, Guid), Status> {
        self.checkpoint_concurrent_with_token(None, Vec::new())
    }

    pub(crate) fn checkpoint_concurrent_with_token(
        &self,
        explicit_token: Option<Guid>,
        extra_sessions: Vec<(Guid, u64)>,
    ) -> Result<(Guid, Guid), Status> {
        struct InFlightGuard<'a>(&'a Mutex<InFlightColdCheckpoint>);
        impl Drop for InFlightGuard<'_> {
            fn drop(&mut self) {
                let mut guard = self.0.lock().unwrap_or_else(PoisonError::into_inner);
                guard.index_token = None;
                guard.data_token = None;
                guard.index_driver_guid = None;
                guard.data_driver_guid = None;
            }
        }
        let _in_flight_guard = InFlightGuard(&self.in_flight_ckpt);

        let cleanup = |dirs: &CheckpointDirs, token: Guid| {
            dirs.remove(token);
        };

        let shared_token = match explicit_token.filter(|t| !t.is_null()) {
            Some(tok) => tok,
            None => Guid::new(),
        };

        // Phase 1: ColdIndex concurrent CPR checkpoint.
        let index_token = self.index.run_cpr_checkpoint_blocking_with_token(
            Some(shared_token),
            |driver_guid, start| {
                let mut in_flight = self
                    .in_flight_ckpt
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                let token = start()?;
                in_flight.index_token = Some(token);
                in_flight.index_driver_guid = driver_guid;
                Some(token)
            },
        )?;

        // Phase 2: Cold data hybrid log concurrent CPR checkpoint under the SAME `shared_token`.
        let data_token = match self.data.run_cpr_checkpoint_blocking_with_token(
            Some(shared_token),
            ExtraSessions {
                entries: extra_sessions,
                max_total: crate::MAX_CONFIGURABLE_SLOTS,
            },
            |_| None,
            |driver_guid, start| {
                let mut in_flight = self
                    .in_flight_ckpt
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                let token = start()?;
                in_flight.data_token = Some(token);
                in_flight.data_driver_guid = driver_guid;
                Some(token)
            },
        ) {
            Ok(token) => token,
            Err(status) => {
                let mut in_flight = self
                    .in_flight_ckpt
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                cleanup(self.index.checkpoint_dirs(), index_token);
                in_flight.index_token = None;
                in_flight.data_token = None;
                return Err(status);
            }
        };

        let mut in_flight = self
            .in_flight_ckpt
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.data.checkpoint_dirs().is_none() {
            cleanup(self.index.checkpoint_dirs(), index_token);
            in_flight.index_token = None;
            in_flight.data_token = None;
            return Err(Status::IoError);
        }
        in_flight.index_token = None;
        in_flight.data_token = None;
        Ok((data_token, index_token))
    }

    /// Restores the cold index before replaying the data log. A partial
    /// recovery requires a fresh store before accepting more sessions.
    pub fn recover(&mut self, token: Guid) -> Result<RecoveryInfo, Status> {
        if !self.ready || !self.data.recovery_ready() {
            return Err(Status::Aborted);
        }
        let index_token = self.paired_index_token(token)?;
        self.ready = false;
        self.index.recover(index_token)?;
        let mut index = self.index.try_start_session().ok_or(Status::Aborted)?;
        let mut serial = 0;
        let result = self.data.recover_with_index(
            token,
            token,
            Some(&mut |hash, address| {
                serial += 1;
                let completed = Rc::new(Cell::new(None));
                let observed = completed.clone();
                let update =
                    index.update(hash, ColdIndexUpdate::Set(address), serial, move |result| {
                        observed.set(Some(result));
                    });
                let update = if update == Err(Status::Pending) {
                    index.complete_pending(true);
                    completed.get().ok_or(Status::Corruption)?
                } else {
                    update
                };
                match update? {
                    ColdIndexOutcome::Entry(_) => Ok(()),
                    ColdIndexOutcome::Conflict(_) => Err(Status::Corruption),
                }
            }),
        );
        self.ready = result.is_ok();
        result
    }
}
