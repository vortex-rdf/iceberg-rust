// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::HashMap;

use async_trait::async_trait;
use uuid::Uuid;

use crate::error::{Result, invalid_data};
use crate::spec::{DataContentType, DataFile, Operation};
use crate::table::Table;
use crate::transaction::action::CommitStatus;
use crate::transaction::snapshot::merging::{MergingIntent, MergingSnapshotProducer};
use crate::transaction::{ActionCommit, TransactionAction};
use crate::{Error, ErrorKind};

/// Transaction action that encodes row-level changes by adding or removing data and delete files.
#[derive(Clone)]
pub struct RowDeltaAction {
    commit_uuid: Option<Uuid>,
    snapshot_properties: HashMap<String, String>,
    added_data_files: Vec<DataFile>,
    added_delete_files: Vec<DataFile>,
    removed_data_files: Vec<DataFile>,
    removed_delete_files: Vec<DataFile>,
}

impl RowDeltaAction {
    pub(crate) fn new() -> Self {
        Self {
            commit_uuid: None,
            snapshot_properties: HashMap::default(),
            added_data_files: vec![],
            added_delete_files: vec![],
            removed_data_files: vec![],
            removed_delete_files: vec![],
        }
    }

    /// Adds data files to the snapshot.
    pub fn add_data_files(mut self, files: impl IntoIterator<Item = DataFile>) -> Self {
        self.added_data_files.extend(files);
        self
    }

    /// Adds delete files (position deletes, equality deletes, or deletion vectors) to the snapshot.
    pub fn add_delete_files(mut self, files: impl IntoIterator<Item = DataFile>) -> Self {
        self.added_delete_files.extend(files);
        self
    }

    /// Marks existing data files as deleted in the snapshot.
    pub fn remove_data_files(mut self, files: impl IntoIterator<Item = DataFile>) -> Self {
        self.removed_data_files.extend(files);
        self
    }

    /// Marks existing delete files (including replaced deletion vectors) as deleted in the snapshot.
    pub fn remove_delete_files(mut self, files: impl IntoIterator<Item = DataFile>) -> Self {
        self.removed_delete_files.extend(files);
        self
    }

    /// Sets the commit UUID used to name manifests and manifest lists written by this action.
    pub fn set_commit_uuid(mut self, commit_uuid: Uuid) -> Self {
        self.commit_uuid = Some(commit_uuid);
        self
    }

    /// Sets snapshot summary properties.
    pub fn set_snapshot_properties(mut self, snapshot_properties: HashMap<String, String>) -> Self {
        self.snapshot_properties = snapshot_properties;
        self
    }

    fn operation(&self) -> Operation {
        let modifies_data = !self.added_data_files.is_empty() || !self.removed_data_files.is_empty();
        let modifies_deletes =
            !self.added_delete_files.is_empty() || !self.removed_delete_files.is_empty();
        match (modifies_data, modifies_deletes) {
            (true, false) if self.removed_data_files.is_empty() => Operation::Append,
            (false, true) => Operation::Delete,
            _ => Operation::Overwrite,
        }
    }

    fn validate(&self) -> Result<()> {
        if self.added_data_files.is_empty()
            && self.added_delete_files.is_empty()
            && self.removed_data_files.is_empty()
            && self.removed_delete_files.is_empty()
        {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "RowDeltaAction requires at least one added or removed data or delete file",
            ));
        }

        for file in self
            .added_data_files
            .iter()
            .chain(self.removed_data_files.iter())
        {
            if file.content_type() != DataContentType::Data {
                return Err(invalid_data!(
                    "Expected data content type, got {:?} for {}",
                    file.content_type(),
                    file.file_path()
                ));
            }
        }

        for file in self
            .added_delete_files
            .iter()
            .chain(self.removed_delete_files.iter())
        {
            if !matches!(
                file.content_type(),
                DataContentType::PositionDeletes | DataContentType::EqualityDeletes
            ) {
                return Err(invalid_data!(
                    "Expected delete content type, got {:?} for {}",
                    file.content_type(),
                    file.file_path()
                ));
            }
        }

        Ok(())
    }
}

#[async_trait]
impl TransactionAction for RowDeltaAction {
    type State = MergingSnapshotProducer;

    fn new_state(&self) -> MergingSnapshotProducer {
        let builder = MergingIntent::builder()
            .operation(self.operation())
            .snapshot_properties(self.snapshot_properties.clone())
            .added_data_files(self.added_data_files.clone())
            .added_delete_files(self.added_delete_files.clone())
            .removed_data_files(self.removed_data_files.clone())
            .removed_delete_files(self.removed_delete_files.clone());
        let intent = match self.commit_uuid {
            Some(commit_uuid) => builder.commit_uuid(commit_uuid).build(),
            None => builder.build(),
        };
        MergingSnapshotProducer::new(intent)
    }

    async fn commit(
        &self,
        state: &mut MergingSnapshotProducer,
        table: &Table,
    ) -> Result<ActionCommit> {
        self.validate()?;
        state.apply(table).await
    }

    async fn cleanup(self, state: MergingSnapshotProducer, table: &Table, status: CommitStatus) {
        state.cleanup(table, status).await
    }
}
