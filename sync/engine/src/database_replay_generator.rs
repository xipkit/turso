use std::{collections::HashMap, sync::Arc};

use turso_parser::parser::Parser;

use crate::{
    alloc::{TursoAllocExt, TursoVecExt},
    database_tape::{run_stmt_once, DatabaseReplaySessionOpts},
    errors::Error,
    types::{
        Coro, DatabaseChangeType, DatabaseRowMutation, DatabaseTapeRowChange,
        DatabaseTapeRowChangeType,
    },
    Result,
};

pub struct DatabaseReplayGenerator {
    pub conn: Arc<turso_core::Connection>,
    pub opts: DatabaseReplaySessionOpts,
}

pub struct ReplayInfo {
    pub change_type: DatabaseChangeType,
    pub query: String,
    pub pk_column_indices: Option<Vec<usize>>,
    pub rowid_alias_pk_column_index: Option<usize>,
    pub column_names: Vec<String>,
    pub is_ddl_replay: bool,
}

const SQLITE_SCHEMA_TABLE: &str = "sqlite_schema";

fn sql_string_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

impl DatabaseReplayGenerator {
    pub fn new(conn: Arc<turso_core::Connection>, opts: DatabaseReplaySessionOpts) -> Self {
        Self { conn, opts }
    }
    pub fn create_mutation(
        &self,
        info: &ReplayInfo,
        change: &DatabaseTapeRowChange,
    ) -> Result<DatabaseRowMutation> {
        match &change.change {
            DatabaseTapeRowChangeType::Delete { before, .. } => Ok(DatabaseRowMutation {
                change_time: change.change_time,
                table_name: change.table_name.to_string(),
                id: change.id,
                change_type: info.change_type,
                before: Some(self.create_row_full(info, before)),
                after: None,
                updates: None,
            }),
            DatabaseTapeRowChangeType::Insert { after } => Ok(DatabaseRowMutation {
                change_time: change.change_time,
                table_name: change.table_name.to_string(),
                id: change.id,
                change_type: info.change_type,
                before: None,
                after: Some(self.create_row_full(info, after)),
                updates: None,
            }),
            DatabaseTapeRowChangeType::Update {
                before,
                after,
                updates,
            } => Ok(DatabaseRowMutation {
                change_time: change.change_time,
                table_name: change.table_name.to_string(),
                id: change.id,
                change_type: info.change_type,
                before: Some(self.create_row_full(info, before)),
                after: Some(self.create_row_full(info, after)),
                updates: updates
                    .as_ref()
                    .map(|updates| self.create_row_update(info, updates)),
            }),
        }
    }
    fn create_row_full(
        &self,
        info: &ReplayInfo,
        values: &[turso_core::Value],
    ) -> HashMap<String, turso_core::Value> {
        let mut row = HashMap::with_capacity(info.column_names.len());
        for (i, value) in values.iter().enumerate() {
            row.insert(info.column_names[i].clone(), value.clone());
        }
        row
    }
    fn create_row_update(
        &self,
        info: &ReplayInfo,
        updates: &[turso_core::Value],
    ) -> HashMap<String, turso_core::Value> {
        let mut row = HashMap::with_capacity(info.column_names.len());
        assert!(updates.len() % 2 == 0);
        let columns_cnt = updates.len() / 2;
        for (i, value) in updates.iter().take(columns_cnt).enumerate() {
            let updated = match value {
                turso_core::Value::Numeric(turso_core::Numeric::Integer(x @ (1 | 0))) => *x > 0,
                _ => {
                    panic!("unexpected 'changes' binary record first-half component: {value:?}")
                }
            };
            if !updated {
                continue;
            }
            row.insert(
                info.column_names[i].clone(),
                updates[columns_cnt + i].clone(),
            );
        }
        row
    }
    pub fn replay_values(
        &self,
        info: &ReplayInfo,
        change: DatabaseChangeType,
        id: i64,
        mut record: crate::alloc::Vec<turso_core::Value>,
        updates: Option<crate::alloc::Vec<turso_core::Value>>,
    ) -> crate::alloc::Vec<turso_core::Value> {
        if info.is_ddl_replay {
            return <crate::alloc::Vec<turso_core::Value> as TursoAllocExt>::new();
        }
        match change {
            DatabaseChangeType::Delete => {
                unreachable!("DELETE replay values are built by replay_delete_values")
            }
            DatabaseChangeType::Insert => {
                if let Some(pk) = info.rowid_alias_pk_column_index {
                    record[pk] = turso_core::Value::from_i64(id);
                    return record;
                }
                if self.opts.use_implicit_rowid && info.pk_column_indices.is_none() {
                    record.push(turso_core::Value::from_i64(id));
                }
                record
            }
            DatabaseChangeType::Update => {
                let mut updates = updates.unwrap();
                assert!(updates.len() % 2 == 0);
                let columns_cnt = updates.len() / 2;
                let mut values =
                    <crate::alloc::Vec<turso_core::Value> as TursoVecExt<_>>::with_capacity(
                        columns_cnt + 1,
                    );
                for i in 0..columns_cnt {
                    let changed = match updates[i] {
                        turso_core::Value::Numeric(turso_core::Numeric::Integer(x @ (1 | 0))) => {
                            x > 0
                        }
                        _ => panic!(
                            "unexpected 'changes' binary record first-half component: {:?}",
                            updates[i]
                        ),
                    };
                    if !changed {
                        continue;
                    }
                    let value =
                        std::mem::replace(&mut updates[i + columns_cnt], turso_core::Value::Null);
                    values.push(value);
                }
                if let Some(pk_column_indices) = &info.pk_column_indices {
                    for pk in pk_column_indices {
                        let value = if info.rowid_alias_pk_column_index == Some(*pk) {
                            turso_core::Value::from_i64(id)
                        } else {
                            std::mem::replace(&mut record[*pk], turso_core::Value::Null)
                        };
                        values.push(value);
                    }
                } else {
                    values.push(turso_core::Value::from_i64(id));
                }
                values
            }
            DatabaseChangeType::Commit => {
                // COMMIT records are handled at the tape level, not here
                <crate::alloc::Vec<turso_core::Value> as TursoAllocExt>::new()
            }
        }
    }

    pub fn replay_delete_values(
        &self,
        info: &ReplayInfo,
        id: i64,
        mut before: crate::alloc::Vec<turso_core::Value>,
        key: Option<crate::alloc::Vec<turso_core::Value>>,
    ) -> Result<crate::alloc::Vec<turso_core::Value>> {
        if info.is_ddl_replay {
            return Ok(<crate::alloc::Vec<turso_core::Value> as TursoAllocExt>::new());
        }
        if let Some(key) = key {
            let Some(pk_column_indices) = info.pk_column_indices.as_ref() else {
                return Err(Error::DatabaseTapeError(format!(
                    "DELETE primary-key projection cannot be used with a rowid replay query: {}",
                    info.query
                )));
            };
            if key.len() != pk_column_indices.len() {
                return Err(Error::DatabaseTapeError(format!(
                    "DELETE primary-key projection has {} values, expected {}: {}",
                    key.len(),
                    pk_column_indices.len(),
                    info.query
                )));
            }
            return Ok(key);
        }
        let Some(pk_column_indices) = info.pk_column_indices.as_ref() else {
            return Ok(crate::alloc::vec![turso_core::Value::from_i64(id)]);
        };
        let mut values = <crate::alloc::Vec<turso_core::Value> as TursoAllocExt>::new();
        for &pk in pk_column_indices {
            let value = if info.rowid_alias_pk_column_index == Some(pk) {
                turso_core::Value::from_i64(id)
            } else {
                let Some(value) = before.get_mut(pk) else {
                    return Err(Error::DatabaseTapeError(format!(
                        "DELETE before image is missing primary-key column {pk}: {}",
                        info.query
                    )));
                };
                std::mem::replace(value, turso_core::Value::Null)
            };
            values.push(value);
        }
        Ok(values)
    }

    /// Whether a DELETE replay must fall back to the implicit rowid: only when
    /// the change carries neither a primary-key projection nor a before image.
    /// In that case the rowid is the row's only identity, so replaying it
    /// requires rowid preservation — and `delete_query` additionally rejects
    /// the fallback for tables whose PRIMARY KEY is not the rowid, where a
    /// rowid-based delete could target the wrong row.
    pub(crate) fn delete_uses_rowid(
        &self,
        before: &[turso_core::Value],
        key: Option<&[turso_core::Value]>,
    ) -> Result<bool> {
        if key.is_some() {
            return Ok(false);
        }
        if !before.is_empty() {
            return Ok(false);
        }
        if self.opts.use_implicit_rowid {
            return Ok(true);
        }
        Err(Error::DatabaseTapeError(
            "DELETE replay without a row image requires implicit rowid preservation".to_string(),
        ))
    }

    pub async fn replay_info<Ctx>(
        &self,
        coro: &Coro<Ctx>,
        change: &DatabaseTapeRowChange,
    ) -> Result<ReplayInfo> {
        tracing::trace!("replay: change={:?}", change);
        let table_name = &change.table_name;

        if table_name == SQLITE_SCHEMA_TABLE {
            // sqlite_schema table: type, name, tbl_name, rootpage, sql
            match &change.change {
                DatabaseTapeRowChangeType::Delete { before, .. } => {
                    assert!(before.len() == 5);
                    let Some(turso_core::Value::Text(entity_type)) = before.first() else {
                        panic!(
                            "unexpected 'type' column of sqlite_schema table: {:?}",
                            before.first()
                        );
                    };
                    let Some(turso_core::Value::Text(entity_name)) = before.get(1) else {
                        panic!(
                            "unexpected 'name' column of sqlite_schema table: {:?}",
                            before.get(1)
                        );
                    };
                    let query = format!("DROP {} {}", entity_type.as_str(), entity_name.as_str());
                    let delete = ReplayInfo {
                        change_type: DatabaseChangeType::Delete,
                        query,
                        pk_column_indices: None,
                        rowid_alias_pk_column_index: None,
                        column_names: Vec::new(),
                        is_ddl_replay: true,
                    };
                    Ok(delete)
                }
                DatabaseTapeRowChangeType::Insert { after } => {
                    assert!(after.len() == 5);
                    let Some(turso_core::Value::Text(sql)) = after.last() else {
                        return Err(Error::DatabaseTapeError(format!(
                            "unexpected 'sql' column of sqlite_schema table: {:?}",
                            after.last()
                        )));
                    };
                    let insert = ReplayInfo {
                        change_type: DatabaseChangeType::Insert,
                        query: sql.as_str().to_string(),
                        pk_column_indices: None,
                        rowid_alias_pk_column_index: None,
                        column_names: Vec::new(),
                        is_ddl_replay: true,
                    };
                    Ok(insert)
                }
                DatabaseTapeRowChangeType::Update { updates, .. } => {
                    let Some(updates) = updates else {
                        return Err(Error::DatabaseTapeError(
                            "'updates' column of CDC table must be populated".to_string(),
                        ));
                    };
                    assert!(updates.len() % 2 == 0);
                    assert!(updates.len() / 2 == 5);
                    let turso_core::Value::Text(ddl_stmt) = updates.last().unwrap() else {
                        panic!(
                            "unexpected 'sql' column of sqlite_schema table update record: {:?}",
                            updates.last()
                        );
                    };
                    let update = ReplayInfo {
                        change_type: DatabaseChangeType::Update,
                        query: ddl_stmt.as_str().to_string(),
                        pk_column_indices: None,
                        rowid_alias_pk_column_index: None,
                        column_names: Vec::new(),
                        is_ddl_replay: true,
                    };
                    Ok(update)
                }
            }
        } else {
            match &change.change {
                DatabaseTapeRowChangeType::Delete { before, key } => {
                    let use_rowid = self.delete_uses_rowid(before, key.as_deref())?;
                    let delete = self.delete_query(coro, table_name, use_rowid).await?;
                    Ok(delete)
                }
                DatabaseTapeRowChangeType::Update { updates, after, .. } => {
                    if let Some(updates) = updates {
                        assert!(updates.len() % 2 == 0);
                        let columns_cnt = updates.len() / 2;
                        let mut columns = Vec::with_capacity(columns_cnt);
                        for value in updates.iter().take(columns_cnt) {
                            columns.push(match value {
                                turso_core::Value::Numeric(turso_core::Numeric::Integer(x @ (1 | 0))) => *x > 0,
                                _ => panic!("unexpected 'changes' binary record first-half component: {value:?}")
                            });
                        }
                        let update = self.update_query(coro, table_name, &columns).await?;
                        Ok(update)
                    } else {
                        let upsert = self.upsert_query(coro, table_name, after.len()).await?;
                        Ok(upsert)
                    }
                }
                DatabaseTapeRowChangeType::Insert { after } => {
                    let insert = self.upsert_query(coro, table_name, after.len()).await?;
                    Ok(insert)
                }
            }
        }
    }
    pub(crate) async fn update_query<Ctx>(
        &self,
        coro: &Coro<Ctx>,
        table_name: &str,
        columns: &[bool],
    ) -> Result<ReplayInfo> {
        let (column_names, pk_column_indices, rowid_alias_pk_column_index) =
            self.writable_columns(coro, table_name).await?;
        // The CDC record may have fewer columns than the current schema
        // (e.g. records captured before ALTER TABLE ADD COLUMN).
        // Only reference columns present in the record.
        let record_len = columns.len();
        let record_columns = if record_len < column_names.len() {
            &column_names[..record_len]
        } else {
            &column_names[..]
        };
        let mut pk_predicates = Vec::with_capacity(1);
        let mut column_updates = Vec::with_capacity(1);
        for &idx in &pk_column_indices {
            if idx >= record_columns.len() {
                return Err(Error::DatabaseTapeError(format!(
                    "primary key column index {} is outside CDC record with {} columns for table '{}'",
                    idx, record_columns.len(), table_name
                )));
            }
            pk_predicates.push(format!("{} = ?", quote_ident(&record_columns[idx])));
        }
        for (idx, name) in record_columns.iter().enumerate() {
            if columns[idx] {
                column_updates.push(format!("{} = ?", quote_ident(name)));
            }
        }
        let quoted_table_name = quote_ident(table_name);
        let (query, pk_column_indices) = if pk_column_indices.is_empty() {
            (
                format!(
                    "UPDATE {quoted_table_name} SET {} WHERE rowid = ?",
                    column_updates.join(", ")
                ),
                None,
            )
        } else {
            (
                format!(
                    "UPDATE {quoted_table_name} SET {} WHERE {}",
                    column_updates.join(", "),
                    pk_predicates.join(" AND ")
                ),
                Some(pk_column_indices),
            )
        };
        Ok(ReplayInfo {
            change_type: DatabaseChangeType::Update,
            query,
            column_names: record_columns.to_vec(),
            pk_column_indices,
            rowid_alias_pk_column_index,
            is_ddl_replay: false,
        })
    }
    pub(crate) async fn upsert_query<Ctx>(
        &self,
        coro: &Coro<Ctx>,
        table_name: &str,
        columns: usize,
    ) -> Result<ReplayInfo> {
        let (column_names, pk_column_indices, rowid_alias_pk_column_index) =
            self.writable_columns(coro, table_name).await?;
        // The CDC record may have fewer columns than the current schema
        // (e.g. records captured before ALTER TABLE ADD COLUMN).
        // Only reference columns present in the record.
        let record_columns = if columns < column_names.len() {
            &column_names[..columns]
        } else {
            &column_names[..]
        };
        let conflict_clause = if !pk_column_indices.is_empty() {
            let mut pk_column_names = Vec::new();
            for &idx in &pk_column_indices {
                if idx >= record_columns.len() {
                    return Err(Error::DatabaseTapeError(format!(
                        "primary key column index {} is outside CDC record with {} columns for table '{}'",
                        idx, record_columns.len(), table_name
                    )));
                }
                pk_column_names.push(quote_ident(&record_columns[idx]));
            }
            let mut update_clauses = Vec::new();
            for name in record_columns {
                let name = quote_ident(name);
                update_clauses.push(format!("{name} = excluded.{name}"));
            }
            format!(
                " ON CONFLICT({}) DO UPDATE SET {}",
                pk_column_names.join(","),
                update_clauses.join(",")
            )
        } else {
            String::new()
        };
        let quoted_table_name = quote_ident(table_name);
        if !self.opts.use_implicit_rowid || !pk_column_indices.is_empty() {
            let col_list = record_columns
                .iter()
                .map(|name| quote_ident(name))
                .collect::<Vec<_>>()
                .join(", ");
            let placeholders = ["?"].repeat(columns).join(",");
            let query = format!(
                "INSERT INTO {quoted_table_name}({col_list}) VALUES ({placeholders}){conflict_clause}"
            );
            return Ok(ReplayInfo {
                change_type: DatabaseChangeType::Insert,
                query,
                pk_column_indices: (!pk_column_indices.is_empty()).then_some(pk_column_indices),
                rowid_alias_pk_column_index,
                column_names: record_columns.to_vec(),
                is_ddl_replay: false,
            });
        };
        let mut insert_columns = record_columns.to_vec();
        let original_column_names = insert_columns.clone();
        insert_columns.push("rowid".to_string());

        let placeholders = ["?"].repeat(columns + 1).join(",");
        let col_list = insert_columns
            .iter()
            .map(|name| quote_ident(name))
            .collect::<Vec<_>>()
            .join(", ");
        let insert_kind = if conflict_clause.is_empty() {
            "INSERT OR REPLACE"
        } else {
            "INSERT"
        };
        let query = format!(
            "{insert_kind} INTO {quoted_table_name}({col_list}) VALUES ({placeholders}){conflict_clause}"
        );
        Ok(ReplayInfo {
            change_type: DatabaseChangeType::Insert,
            query,
            column_names: original_column_names,
            pk_column_indices: None,
            rowid_alias_pk_column_index: None,
            is_ddl_replay: false,
        })
    }
    pub(crate) async fn delete_query<Ctx>(
        &self,
        coro: &Coro<Ctx>,
        table_name: &str,
        use_rowid: bool,
    ) -> Result<ReplayInfo> {
        let (column_names, pk_column_indices, rowid_alias_pk_column_index) =
            self.writable_columns(coro, table_name).await?;
        let mut pk_predicates = Vec::with_capacity(1);
        for &idx in &pk_column_indices {
            pk_predicates.push(format!("{} = ?", quote_ident(&column_names[idx])));
        }
        let use_implicit_rowid = self.opts.use_implicit_rowid;
        let quoted_table_name = quote_ident(table_name);
        if use_rowid || pk_column_indices.is_empty() {
            // A rowid-based delete is exact only when the rowid IS the row's
            // identity: tables with no PRIMARY KEY, or a rowid-alias INTEGER
            // PRIMARY KEY. For any other PK the local rowid can diverge from
            // the remote's, so a delete that arrived without a primary-key
            // projection (and without a before image) must fail instead of
            // possibly deleting the wrong row. A current server always encodes
            // the projection for such tables, so this only rejects logs from
            // servers predating the portable delete extension.
            if use_rowid && !pk_column_indices.is_empty() && rowid_alias_pk_column_index.is_none() {
                return Err(Error::DatabaseTapeError(format!(
                    "DELETE for table '{table_name}' has no primary-key projection and no before image, but its PRIMARY KEY is not the rowid; refusing rowid-based replay"
                )));
            }
            let query = format!("DELETE FROM {quoted_table_name} WHERE rowid = ?");
            tracing::trace!("delete_query: table_name={table_name}, query={query}, use_implicit_rowid={use_implicit_rowid}");
            return Ok(ReplayInfo {
                change_type: DatabaseChangeType::Delete,
                query,
                column_names,
                pk_column_indices: None,
                rowid_alias_pk_column_index: None,
                is_ddl_replay: false,
            });
        }
        let pk_predicates = pk_predicates.join(" AND ");
        let query = format!("DELETE FROM {quoted_table_name} WHERE {pk_predicates}");

        tracing::trace!("delete_query: table_name={table_name}, query={query}, use_implicit_rowid={use_implicit_rowid}");
        Ok(ReplayInfo {
            change_type: DatabaseChangeType::Delete,
            query,
            column_names,
            pk_column_indices: Some(pk_column_indices),
            rowid_alias_pk_column_index,
            is_ddl_replay: false,
        })
    }

    pub async fn rename_and_drop_local_columns_to_match_remote<Ctx>(
        &self,
        coro: &Coro<Ctx>,
        create_table: &str,
    ) -> Result<()> {
        let mut parser = Parser::new(create_table.as_bytes());
        let Some(Ok(turso_parser::ast::Cmd::Stmt(turso_parser::ast::Stmt::CreateTable {
            tbl_name,
            body: turso_parser::ast::CreateTableBody::ColumnsAndConstraints { columns, .. },
            ..
        }))) = parser.next()
        else {
            return Ok(());
        };
        let table_name = tbl_name.name.as_str();
        let Some(mut local_columns) = self.local_column_definitions(coro, table_name).await? else {
            return Ok(());
        };
        let (renamed_columns, dropped_columns) =
            renamed_and_dropped_columns(&local_columns, &columns);
        let dropped_columns = dropped_columns
            .into_iter()
            .map(|name| name.as_str().to_string())
            .collect::<Vec<_>>();
        let renamed_any_column = !renamed_columns.is_empty();
        for (old_name, new_name) in renamed_columns {
            let rename_column =
                format!("ALTER TABLE {tbl_name} RENAME COLUMN {old_name} TO {new_name}");
            self.execute_ddl(&rename_column)?;
        }
        if dropped_columns.is_empty() {
            return Ok(());
        }
        if renamed_any_column {
            // RENAME COLUMN also changes the expressions of the generated
            // columns that use the renamed column.
            local_columns = self
                .local_column_definitions(coro, table_name)
                .await?
                .expect("RENAME COLUMN keeps the table");
        }
        self.drop_columns_and_their_users(
            &tbl_name,
            &mut local_columns,
            dropped_columns,
            &columns,
        )?;
        Ok(())
    }

    /// Execute a DDL statement idempotently: CREATE TABLE for an existing table
    /// drops the generated columns that it removes or changes, changes the
    /// regular columns to the remote definition if core can, and adds the
    /// columns that are missing, named schema objects are skipped when already
    /// present, and `ALTER TABLE ADD COLUMN` only adds missing columns. Falls
    /// back to direct execution for other DDL.
    pub async fn execute_ddl_idempotent<Ctx>(&self, coro: &Coro<Ctx>, ddl: &str) -> Result<()> {
        let mut parser = Parser::new(ddl.as_bytes());
        let Some(Ok(turso_parser::ast::Cmd::Stmt(mut stmt))) = parser.next() else {
            self.execute_ddl(ddl)?;
            return Ok(());
        };
        match &mut stmt {
            turso_parser::ast::Stmt::CreateTable {
                if_not_exists,
                tbl_name,
                body,
                ..
            } => {
                *if_not_exists = true;
                let table_name = tbl_name.name.as_str();
                let Some(mut local_columns) =
                    self.local_column_definitions(coro, table_name).await?
                else {
                    // the local table didn't exist
                    self.execute_ddl(ddl)?;
                    return Ok(());
                };
                if let turso_parser::ast::CreateTableBody::ColumnsAndConstraints {
                    columns: remote_columns,
                    ..
                } = body
                {
                    // drop the generated columns that were changed
                    let changed_columns = local_columns
                        .iter()
                        .filter(|column| {
                            generated_column_changed_between_local_and_remote(
                                column,
                                remote_columns,
                            )
                        })
                        .map(|column| column.col_name.as_str().to_string())
                        .collect();
                    self.drop_columns_and_their_users(
                        tbl_name,
                        &mut local_columns,
                        changed_columns,
                        remote_columns,
                    )?;
                    // give the regular columns the definition of the remote column
                    for local_column in &local_columns {
                        let Some(remote_column) = remote_columns.iter().find(|column| {
                            column
                                .col_name
                                .as_str()
                                .eq_ignore_ascii_case(local_column.col_name.as_str())
                        }) else {
                            continue;
                        };
                        // A changed generated column was dropped above and is added
                        // again from the remote definition, so this changes only
                        // regular columns.
                        if is_generated(local_column)
                            || is_generated(remote_column)
                            || local_column.to_string() == remote_column.to_string()
                        {
                            continue;
                        }
                        let alter_column = format!(
                            "ALTER TABLE {tbl_name} ALTER COLUMN {} TO {remote_column}",
                            local_column.col_name
                        );
                        self.execute_ddl_if_it_compiles(&alter_column)?;
                    }
                    // add the missing remote columns
                    for column in remote_columns {
                        if has_column(&local_columns, column.col_name.as_str()) {
                            continue;
                        }
                        let add_column = format!("ALTER TABLE {tbl_name} ADD COLUMN {column}");
                        self.execute_ddl(&add_column)?;
                    }
                }
                Ok(())
            }
            turso_parser::ast::Stmt::CreateIndex { idx_name, .. } => {
                if self
                    .schema_object_exists(coro, "index", idx_name.name.as_str())
                    .await?
                {
                    return Ok(());
                }
                self.execute_ddl(ddl)?;
                Ok(())
            }
            turso_parser::ast::Stmt::CreateTrigger { trigger_name, .. } => {
                if self
                    .schema_object_exists(coro, "trigger", trigger_name.name.as_str())
                    .await?
                {
                    return Ok(());
                }
                self.execute_ddl(ddl)?;
                Ok(())
            }
            turso_parser::ast::Stmt::CreateMaterializedView { view_name, .. }
            | turso_parser::ast::Stmt::CreateView { view_name, .. } => {
                if self
                    .schema_object_exists(coro, "view", view_name.name.as_str())
                    .await?
                {
                    return Ok(());
                }
                self.execute_ddl(ddl)?;
                Ok(())
            }
            turso_parser::ast::Stmt::AlterTable(turso_parser::ast::AlterTable {
                name: tbl_name,
                body: turso_parser::ast::AlterTableBody::AddColumn(col_def),
            }) => {
                let table_name = tbl_name.name.as_str();
                let local_columns = self
                    .local_column_definitions(coro, table_name)
                    .await?
                    .unwrap_or_default();
                let col_name = col_def.col_name.as_str();

                if has_column(&local_columns, col_name) {
                    tracing::debug!(
                        "execute_ddl_idempotent: column {col_name} already exists in {table_name}, skipping"
                    );
                } else {
                    self.execute_ddl(ddl)?;
                }
                Ok(())
            }
            _ => {
                self.conn.execute(ddl)?;
                Ok(())
            }
        }
    }

    /// Drops the columns `names` of the table `tbl_name`, and removes them from
    /// `local_columns`, the current columns of the table. Core refuses to drop
    /// a column that a generated column uses. So this also drops each
    /// generated column that uses a column of `names`, directly or through
    /// other generated columns, and it drops a column only when no remaining
    /// column uses it. The caller then adds those generated columns again
    /// from `remote_columns`.
    fn drop_columns_and_their_users(
        &self,
        tbl_name: &turso_parser::ast::QualifiedName,
        local_columns: &mut Vec<turso_parser::ast::ColumnDefinition>,
        mut names: Vec<String>,
        remote_columns: &[turso_parser::ast::ColumnDefinition],
    ) -> Result<()> {
        if names.is_empty() {
            return Ok(());
        }
        let users = generated_columns_that_use(local_columns, &names);
        if !users.is_empty() {
            // The users are added again from `remote_columns`. A generated
            // column gets its values again, but a regular column stays empty.
            // A user that the remote table has as a regular column comes from
            // a wrong match of the columns, for example after the remote
            // renamed columns in a chain.
            let regular_users = users
                .iter()
                .filter(|user| {
                    !remote_columns.iter().any(|column| {
                        column.col_name.as_str().eq_ignore_ascii_case(user) && is_generated(column)
                    })
                })
                .cloned()
                .collect::<Vec<_>>();
            if !regular_users.is_empty() {
                return Err(Error::DatabaseTapeError(format!(
                    "the generated columns {} of table {tbl_name} use a dropped column, but the remote table does not have them as generated columns",
                    regular_users.join(", ")
                )));
            }
            names.extend(users.iter().cloned());
            // The users are added again at the end of the table. A pull
            // matches the values of a row with the columns by position, so the
            // columns that stay must be the first columns of the remote table.
            // A column that stays and is generated on one side only also comes
            // from a wrong match of the columns. So does a regular column that
            // stays with another type than the remote column at its place, for
            // example after the remote dropped a column and gave its name to
            // another column.
            let Some(staying_columns) =
                staying_columns_with_remote(local_columns, &names, remote_columns)
            else {
                return Err(Error::DatabaseTapeError(format!(
                    "the generated columns {} of table {tbl_name} use a dropped column, but they are not the last columns of the remote table",
                    users.join(", ")
                )));
            };
            if let Some((column, _)) = staying_columns
                .iter()
                .find(|(column, remote_column)| is_generated(column) != is_generated(remote_column))
            {
                return Err(Error::DatabaseTapeError(format!(
                    "the generated columns {} of table {tbl_name} use a dropped column, but the column {} is generated on one side only",
                    users.join(", "),
                    column.col_name
                )));
            }
            if let Some((column, _)) = staying_columns.iter().find(|(column, remote_column)| {
                !is_generated(column)
                    && !is_generated(remote_column)
                    && !same_type(column, remote_column)
            }) {
                return Err(Error::DatabaseTapeError(format!(
                    "the generated columns {} of table {tbl_name} use a dropped column, but the column {} has another type in the remote table",
                    users.join(", "),
                    column.col_name
                )));
            }
        }
        while let Some(index) = next_column_to_drop(local_columns, &names) {
            let dropped = local_columns.remove(index);
            let drop_column = format!("ALTER TABLE {tbl_name} DROP COLUMN {}", dropped.col_name);
            self.execute_ddl(&drop_column)?;
        }
        Ok(())
    }

    /// Returns `None` if there is no matching local table
    async fn local_column_definitions<Ctx>(
        &self,
        coro: &Coro<Ctx>,
        table_name: &str,
    ) -> Result<Option<Vec<turso_parser::ast::ColumnDefinition>>> {
        let table_name_literal = sql_string_literal(table_name);
        let mut stmt = self.conn.prepare(format!(
            "SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = {table_name_literal} COLLATE NOCASE"
        ))?;
        let Some(row) = run_stmt_once(coro, &mut stmt).await? else {
            return Ok(None);
        };
        let turso_core::Value::Text(sql) = row.get_value(0) else {
            return Err(Error::DatabaseTapeError(format!(
                "unexpected sql column type for table '{table_name}' in sqlite_schema"
            )));
        };
        let sql = sql.as_str().to_string();
        let mut parser = Parser::new(sql.as_bytes());
        let Some(Ok(turso_parser::ast::Cmd::Stmt(turso_parser::ast::Stmt::CreateTable {
            body: turso_parser::ast::CreateTableBody::ColumnsAndConstraints { columns, .. },
            ..
        }))) = parser.next()
        else {
            return Err(Error::DatabaseTapeError(format!(
                "unexpected definition of table '{table_name}' in sqlite_schema: {sql}"
            )));
        };
        Ok(Some(columns))
    }

    fn execute_ddl(&self, ddl: &str) -> Result<()> {
        self.conn.execute(ddl).map_err(|error| {
            Error::DatabaseTapeError(format!("failed to execute DDL `{ddl}`: {error}"))
        })
    }

    /// Executes the DDL, or skips it if core refuses to compile it. Core refuses an ALTER
    /// COLUMN of a PRIMARY KEY, UNIQUE or indexed (in MVCC) column at compile time, before
    /// it changes the database.
    fn execute_ddl_if_it_compiles(&self, ddl: &str) -> Result<()> {
        let mut statement = match self.conn.prepare(ddl) {
            Ok(statement) => statement,
            Err(
                error @ (turso_core::LimboError::ParseError(_)
                | turso_core::LimboError::LexerError(_)),
            ) => {
                tracing::warn!("skip DDL `{ddl}` that core refuses: {error}");
                return Ok(());
            }
            Err(error) => {
                return Err(Error::DatabaseTapeError(format!(
                    "failed to prepare DDL `{ddl}`: {error}"
                )))
            }
        };
        statement.run_ignore_rows().map_err(|error| {
            Error::DatabaseTapeError(format!("failed to execute DDL `{ddl}`: {error}"))
        })
    }

    async fn schema_object_exists<Ctx>(
        &self,
        coro: &Coro<Ctx>,
        object_type: &str,
        name: &str,
    ) -> Result<bool> {
        let object_type = sql_string_literal(object_type);
        let name = sql_string_literal(name);
        let query =
            format!("SELECT 1 FROM sqlite_schema WHERE type = {object_type} AND name = {name}");
        let mut stmt = self.conn.prepare(query)?;
        Ok(run_stmt_once(coro, &mut stmt).await?.is_some())
    }

    /// Returns which columns can be INSERTed or UPDATEd, skipping generated columns.
    /// Returns `(Vec<col_name>, Vec<pk_column_indices>, Option<rowid_alias_pk_column_index>)`
    async fn writable_columns<Ctx>(
        &self,
        coro: &Coro<Ctx>,
        table_name: &str,
    ) -> Result<(Vec<String>, Vec<usize>, Option<usize>)> {
        let table_name_literal = sql_string_literal(table_name);
        let mut table_info_stmt = self.conn.prepare(format!(
            "SELECT cid, name, type, pk FROM pragma_table_info({table_name_literal})"
        ))?;
        let mut pk_columns = Vec::with_capacity(1);
        let mut column_names = Vec::new();
        let mut column_types = Vec::new();
        while let Some(column) = run_stmt_once(coro, &mut table_info_stmt).await? {
            let turso_core::Value::Numeric(turso_core::Numeric::Integer(column_id)) =
                column.get_value(0)
            else {
                return Err(Error::DatabaseTapeError(
                    "unexpected column type for pragma_table_info query".to_string(),
                ));
            };
            let turso_core::Value::Text(name) = column.get_value(1) else {
                return Err(Error::DatabaseTapeError(
                    "unexpected column type for pragma_table_info query".to_string(),
                ));
            };
            let turso_core::Value::Text(column_type) = column.get_value(2) else {
                return Err(Error::DatabaseTapeError(
                    "unexpected column type for pragma_table_info query".to_string(),
                ));
            };
            let turso_core::Value::Numeric(turso_core::Numeric::Integer(pk)) = column.get_value(3)
            else {
                return Err(Error::DatabaseTapeError(
                    "unexpected column type for pragma_table_info query".to_string(),
                ));
            };
            let column_id = usize::try_from(*column_id).map_err(|_| {
                Error::DatabaseTapeError(format!(
                    "negative column index returned for table '{table_name}'"
                ))
            })?;
            if column_id != column_names.len() {
                return Err(Error::DatabaseTapeError(format!(
                    "non-contiguous column index {column_id} returned for table '{table_name}'"
                )));
            }
            if *pk > 0 {
                let pk_ordinal = usize::try_from(*pk).map_err(|_| {
                    Error::DatabaseTapeError(format!(
                        "invalid primary key ordinal returned for table '{table_name}'"
                    ))
                })?;
                pk_columns.push((pk_ordinal, column_id));
            }
            column_names.push(name.as_str().to_string());
            column_types.push(column_type.as_str().to_string());
        }
        pk_columns.sort_unstable_by_key(|(ordinal, _)| *ordinal);
        let pk_column_indices = pk_columns
            .into_iter()
            .map(|(_, column_id)| column_id)
            .collect::<Vec<_>>();
        let rowid_alias_pk_column_index = if pk_column_indices.len() == 1 {
            let pk = pk_column_indices[0];
            column_types
                .get(pk)
                .is_some_and(|column_type| column_type.eq_ignore_ascii_case("INTEGER"))
                .then_some(pk)
        } else {
            None
        };
        Ok((column_names, pk_column_indices, rowid_alias_pk_column_index))
    }
}

/// Matches the columns of the local table with the columns of the remote table
/// by position. Returns the local columns to rename, each with its remote name,
/// and the local columns to drop.
fn renamed_and_dropped_columns<'a>(
    local_columns: &'a [turso_parser::ast::ColumnDefinition],
    remote_columns: &'a [turso_parser::ast::ColumnDefinition],
) -> (
    Vec<(&'a turso_parser::ast::Name, &'a turso_parser::ast::Name)>,
    Vec<&'a turso_parser::ast::Name>,
) {
    let mut renamed = Vec::new();
    let mut dropped = Vec::new();
    let mut dropped_regular_column = false;
    let mut remote_columns = remote_columns.iter().peekable();
    for (index, local_column) in local_columns.iter().enumerate() {
        let local_name = &local_column.col_name;
        let Some(remote_column) = remote_columns.peek() else {
            dropped.push(local_name);
            continue;
        };
        let remote_name = &remote_column.col_name;
        if local_name
            .as_str()
            .eq_ignore_ascii_case(remote_name.as_str())
        {
            remote_columns.next();
        } else if has_column(&local_columns[index + 1..], remote_name.as_str()) {
            // This doesn't correctly handle a remote transaction that swaps two columns,
            // https://github.com/tursodatabase/turso/issues/9430 . But for now, this is the
            // best we can do. Note that this change didn't introduce the bug.
            dropped_regular_column |= !is_generated(local_column);
            dropped.push(local_name);
        } else if local_columns[index..].iter().all(is_generated)
            && dropped
                .iter()
                .any(|name| name.as_str().eq_ignore_ascii_case(remote_name.as_str()))
        {
            // The remote dropped the column `remote_name` and added it again at
            // the end, so it added the remote columns from here on after that
            // column. A rename to that name would fail, because the local column
            // that is dropped still has it. This column and the later local
            // columns are generated and keep no values, so they are dropped too
            // and added again from the remote table. When one of them is regular,
            // the column goes to the rename, as before: the remote can have
            // renamed it to the dropped name. A drop here would make the match
            // give that name to the next regular column, with its values.
            dropped.push(local_name);
        } else if !is_generated(remote_column)
            && !dropped_regular_column
            && is_generated(local_column)
        {
            // The remote has the regular column `remote_name` where the local
            // table has a generated column. A rename can't make a generated
            // column regular, so the remote dropped this column, for example to
            // add it again after a new column. A rename would make the generated
            // column take the name of the regular column, so the replica would
            // leave that column out of its row writes. A generated column keeps
            // no values, so it is dropped, and the refresh adds it again when
            // the remote table still has it. When a regular local column was
            // dropped, the match before this column can be off, for example
            // after the remote renamed columns in a chain. Then the column goes
            // to the rename, as before, and the checks of the drop report the
            // wrong match.
            dropped.push(local_name);
        } else {
            renamed.push((local_name, remote_name));
            remote_columns.next();
        }
    }
    (renamed, dropped)
}

/// returns true if a local column is generated and the remote either removed it or modified it
fn generated_column_changed_between_local_and_remote(
    local_column: &turso_parser::ast::ColumnDefinition,
    remote_columns: &[turso_parser::ast::ColumnDefinition],
) -> bool {
    if !is_generated(local_column) {
        return false;
    }
    let local_name = local_column.col_name.as_str();
    let Some(remote_column) = remote_columns.iter().find(|remote_column| {
        remote_column
            .col_name
            .as_str()
            .eq_ignore_ascii_case(local_name)
    }) else {
        // remote has removed the gencol
        return true;
    };
    is_generated(remote_column) && remote_column.to_string() != local_column.to_string()
}

/// Returns whether `column` is a generated column.
fn is_generated(column: &turso_parser::ast::ColumnDefinition) -> bool {
    column.constraints.iter().any(|constraint| {
        matches!(
            constraint.constraint,
            turso_parser::ast::ColumnConstraint::Generated { .. }
        )
    })
}

/// Returns the names of the generated columns of `columns` that use a column
/// of `names`, directly or through other generated columns. The result holds
/// no name of `names`.
fn generated_columns_that_use(
    columns: &[turso_parser::ast::ColumnDefinition],
    names: &[String],
) -> Vec<String> {
    let mut users = Vec::new();
    while let Some(user) = columns.iter().find(|column| {
        let name = column.col_name.as_str();
        !contains_name(names, name)
            && !contains_name(&users, name)
            && columns_read_by(column)
                .iter()
                .any(|read| contains_name(names, read) || contains_name(&users, read))
    }) {
        users.push(user.col_name.as_str().to_string());
    }
    users
}

/// Returns each column of `local_columns` that is not in `names`, with the
/// column at its place among the first columns of `remote_columns`. Returns
/// `None` if their names differ: then dropping the columns `names` and adding
/// them again at the end changes the column order of the remote table.
fn staying_columns_with_remote<'a>(
    local_columns: &'a [turso_parser::ast::ColumnDefinition],
    names: &[String],
    remote_columns: &'a [turso_parser::ast::ColumnDefinition],
) -> Option<
    Vec<(
        &'a turso_parser::ast::ColumnDefinition,
        &'a turso_parser::ast::ColumnDefinition,
    )>,
> {
    let mut remote_columns = remote_columns.iter();
    local_columns
        .iter()
        .filter(|column| !contains_name(names, column.col_name.as_str()))
        .map(|column| {
            let remote_column = remote_columns.next()?;
            remote_column
                .col_name
                .as_str()
                .eq_ignore_ascii_case(column.col_name.as_str())
                .then_some((column, remote_column))
        })
        .collect()
}

/// Returns whether the local column `local` has the declared type of the
/// remote column `remote`. It ignores ASCII case. It does not compare the
/// constraints, because core writes them in another form when it writes the
/// table text again after ALTER TABLE, for example a REFERENCES clause as a
/// table FOREIGN KEY.
fn same_type(
    local: &turso_parser::ast::ColumnDefinition,
    remote: &turso_parser::ast::ColumnDefinition,
) -> bool {
    match (&local.col_type, &remote.col_type) {
        (None, None) => true,
        (Some(local), Some(remote)) => local.to_string().eq_ignore_ascii_case(&remote.to_string()),
        _ => false,
    }
}

/// Returns the index in `columns` of the next column of `names` to drop: the
/// last one that no other column of `columns` uses. If each of them is in
/// use, it returns the last one, and core then refuses the drop with an error.
/// That needs a cycle of generated columns, which core refuses to create. The
/// schema comes from another database, so a pull reports an error for it and
/// does not stop the process with an assertion.
fn next_column_to_drop(
    columns: &[turso_parser::ast::ColumnDefinition],
    names: &[String],
) -> Option<usize> {
    let candidates = (0..columns.len())
        .rev()
        .filter(|&index| contains_name(names, columns[index].col_name.as_str()))
        .collect::<Vec<_>>();
    let last = *candidates.first()?;
    let is_unused = |index: usize| {
        let name = columns[index].col_name.as_str();
        columns
            .iter()
            .enumerate()
            .all(|(other, column)| other == index || !contains_name(&columns_read_by(column), name))
    };
    Some(
        candidates
            .into_iter()
            .find(|&index| is_unused(index))
            .unwrap_or(last),
    )
}

/// Returns the names that the expression of the generated column `column`
/// uses, as core finds them, or no names if `column` is not generated.
fn columns_read_by(column: &turso_parser::ast::ColumnDefinition) -> Vec<String> {
    column
        .constraints
        .iter()
        .filter_map(|constraint| match &constraint.constraint {
            turso_parser::ast::ColumnConstraint::Generated { expr, .. } => Some(expr),
            _ => None,
        })
        .flat_map(|expr| turso_core::schema::collect_column_dependencies_of_expr(expr, &[]))
        .collect()
}

/// Returns whether `names` holds `name`. Like SQL, it ignores ASCII case.
fn contains_name(names: &[String], name: &str) -> bool {
    names.iter().any(|other| other.eq_ignore_ascii_case(name))
}

fn has_column(columns: &[turso_parser::ast::ColumnDefinition], name: &str) -> bool {
    columns
        .iter()
        .any(|column| column.col_name.as_str().eq_ignore_ascii_case(name))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{Rng, SeedableRng};
    use rand_chacha::ChaCha8Rng;

    /// The remote drops `k` and renames the generated column `g` to `k`. The
    /// match must rename `g`, and not drop `g` and give the name `k` to the
    /// regular column `z` after it.
    #[test]
    fn match_renames_generated_column_that_a_regular_column_follows() {
        let local = column_definitions(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT, x TEXT, g TEXT AS (upper(x)), z TEXT)",
        );
        let remote = column_definitions(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, x TEXT, k TEXT AS (upper(x)), z TEXT)",
        );
        let (renamed, dropped) = renamed_and_dropped_columns(&local, &remote);
        let renamed = renamed
            .iter()
            .map(|(old_name, new_name)| (old_name.as_str(), new_name.as_str()))
            .collect::<Vec<_>>();
        let dropped = dropped.iter().map(|name| name.as_str()).collect::<Vec<_>>();
        assert_eq!(renamed, vec![("g", "k")]);
        assert_eq!(dropped, vec!["k"]);
    }

    /// The remote renames `x` to `y`, and then the generated column `l`, the
    /// last column, to `x`. Only generated columns follow `l`, so the rule for
    /// a name that the remote added again can apply to it. The match must still
    /// rename `l`, because it drops no column with the name `x`.
    #[test]
    fn match_renames_trailing_generated_column_to_name_of_renamed_column() {
        let local = column_definitions(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, x TEXT, l TEXT AS (upper(x)))",
        );
        let remote = column_definitions(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, y TEXT, x TEXT AS (upper(y)))",
        );
        let (renamed, dropped) = renamed_and_dropped_columns(&local, &remote);
        let renamed = renamed
            .iter()
            .map(|(old_name, new_name)| (old_name.as_str(), new_name.as_str()))
            .collect::<Vec<_>>();
        assert_eq!(renamed, vec![("x", "y"), ("l", "x")]);
        assert!(dropped.is_empty());
    }

    /// The number of random cases of
    /// `fuzz_match_of_remote_drops_renames_and_adds`. Set `SEED` to run other
    /// cases.
    const MATCH_FUZZ_CASES: u64 = 2000;

    /// The remote keeps, drops or renames each column, and adds columns at the
    /// end. A rename gives a new name, or the old name of an earlier column
    /// that the remote renamed. The final remote table shows what the remote
    /// did, so the match must find exactly the renames and the drops of the
    /// remote. Each table writes the names in a random form, with or without
    /// quotes.
    #[test]
    fn fuzz_match_of_remote_drops_renames_and_adds() {
        let seed = crate::tests::seed_u64();
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        for case in 0..MATCH_FUZZ_CASES {
            let local = random_columns(&mut rng);
            let (remote, renamed, dropped) = random_remote_change(&mut rng, &local);
            let local_sql = create_table_sql(&mut rng, &local);
            let remote_sql = create_table_sql(&mut rng, &remote);
            let local_columns = column_definitions(&local_sql);
            let remote_columns = column_definitions(&remote_sql);
            let (actual_renamed, actual_dropped) =
                renamed_and_dropped_columns(&local_columns, &remote_columns);
            let actual_renamed = actual_renamed
                .iter()
                .map(|(old_name, new_name)| {
                    (old_name.as_str().to_string(), new_name.as_str().to_string())
                })
                .collect::<Vec<_>>();
            let actual_dropped = actual_dropped
                .iter()
                .map(|name| name.as_str().to_string())
                .collect::<Vec<_>>();
            assert_eq!(
                (actual_renamed, actual_dropped),
                (renamed, dropped),
                "seed {seed}, case {case}\nlocal:  {local_sql}\nremote: {remote_sql}"
            );
        }
    }

    /// A column of a table in `fuzz_match_of_remote_drops_renames_and_adds`.
    #[derive(Clone, Debug)]
    struct FuzzColumn {
        name: String,
        generated: bool,
    }

    /// What the remote does with a local column in
    /// `fuzz_match_of_remote_drops_renames_and_adds`.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Change {
        Keep,
        Drop,
        Rename,
    }

    /// Returns the column `id` and up to eight more columns with the names
    /// that `column_name` gives for 0, 1, 2 and so on, each regular or
    /// generated at random. `id` is first, so that no table is empty.
    fn random_columns(rng: &mut ChaCha8Rng) -> Vec<FuzzColumn> {
        let count = rng.random_range(0..=8);
        let mut columns = vec![FuzzColumn {
            name: "id".to_string(),
            generated: false,
        }];
        for index in 0..count {
            columns.push(FuzzColumn {
                name: column_name(index),
                generated: rng.random_bool(0.4),
            });
        }
        columns
    }

    /// Returns the name of the column number `index`. An odd number gives a
    /// name with a space, which needs quotes.
    fn column_name(index: usize) -> String {
        if index % 2 == 0 {
            format!("c{index}")
        } else {
            format!("c {index}")
        }
    }

    /// Returns the remote columns after a random change of the table `local`,
    /// as `fuzz_match_of_remote_drops_renames_and_adds` describes it, and the
    /// renames and the drops of the change, in the local order. The first
    /// column, `id`, stays.
    fn random_remote_change(
        rng: &mut ChaCha8Rng,
        local: &[FuzzColumn],
    ) -> (Vec<FuzzColumn>, Vec<(String, String)>, Vec<String>) {
        let mut changes = local[1..]
            .iter()
            .map(|_| match rng.random_range(0..4) {
                0 => Change::Drop,
                1 => Change::Rename,
                _ => Change::Keep,
            })
            .collect::<Vec<_>>();
        // A drop right before a rename gives the remote table of a rename of
        // the dropped column, so the column after one or more drops keeps its
        // name.
        let mut after_drop = false;
        for change in &mut changes {
            if after_drop && *change == Change::Rename {
                *change = Change::Keep;
            }
            after_drop = *change == Change::Drop;
        }
        // A drop of the last column and an added column give the remote table
        // of a rename of the last column.
        let added_columns: usize = if changes.last() == Some(&Change::Drop) {
            0
        } else {
            rng.random_range(0..3)
        };

        let mut remote = vec![local[0].clone()];
        let mut renamed = Vec::new();
        let mut dropped = Vec::new();
        // The old names of the renamed columns that no column has now.
        let mut free_names = Vec::new();
        for (column, change) in local[1..].iter().zip(changes) {
            match change {
                Change::Keep => remote.push(column.clone()),
                Change::Drop => dropped.push(column.name.clone()),
                Change::Rename => {
                    let new_name = if !free_names.is_empty() && rng.random_bool(0.5) {
                        free_names.swap_remove(rng.random_range(0..free_names.len()))
                    } else {
                        format!("r{}", renamed.len())
                    };
                    free_names.push(column.name.clone());
                    renamed.push((column.name.clone(), new_name.clone()));
                    remote.push(FuzzColumn {
                        name: new_name,
                        generated: column.generated,
                    });
                }
            }
        }
        for index in 0..added_columns {
            remote.push(FuzzColumn {
                name: format!("a{index}"),
                generated: rng.random_bool(0.4),
            });
        }
        (remote, renamed, dropped)
    }

    /// Returns a CREATE TABLE statement for `columns`. It writes each name
    /// without quotes, or in double quotes, brackets or backticks, at random,
    /// so that two tables can write a name in other forms.
    fn create_table_sql(rng: &mut ChaCha8Rng, columns: &[FuzzColumn]) -> String {
        let columns = columns
            .iter()
            .map(|column| {
                let name = &column.name;
                let name = match rng.random_range(0..4) {
                    0 if !name.contains(' ') => name.clone(),
                    0 | 1 => format!("\"{name}\""),
                    2 => format!("[{name}]"),
                    _ => format!("`{name}`"),
                };
                if column.generated {
                    format!("{name} TEXT AS (1)")
                } else {
                    format!("{name} TEXT")
                }
            })
            .collect::<Vec<_>>();
        format!("CREATE TABLE t ({})", columns.join(", "))
    }


    /// Returns the column definitions of the CREATE TABLE statement `sql`.
    fn column_definitions(sql: &str) -> Vec<turso_parser::ast::ColumnDefinition> {
        let mut parser = Parser::new(sql.as_bytes());
        let Some(Ok(turso_parser::ast::Cmd::Stmt(turso_parser::ast::Stmt::CreateTable {
            body: turso_parser::ast::CreateTableBody::ColumnsAndConstraints { columns, .. },
            ..
        }))) = parser.next()
        else {
            panic!("not a CREATE TABLE statement: {sql}");
        };
        columns
    }
}
