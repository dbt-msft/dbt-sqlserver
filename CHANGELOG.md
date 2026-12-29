# Changelog

<!-- towncrier release notes start -->

### v1.12.4

#### Features

- `adapter.get_columns_in_relation()` now sets `collation` on each `SQLServerColumn` from `sys.columns.collation_name`, so macros can see a column's collation without another catalog query. It is `None` for non-character columns. ([#927](https://github.com/dbt-msft/dbt-sqlserver/issues/927))
- Add `table_refresh_method: delta`, an opt-in variant of `dml` that deletes and inserts only the rows that differ between the table and the new build, and falls back to the full `dml` swap when that is unsafe or slower. See the README for its limitations, `delta_key` and `delta_max_churn_percent`.

#### Bugfixes

- Snapshots with `hard_deletes: new_record` no longer give the delete marker the same `dbt_scd_id` as the row it closes. ([#939](https://github.com/dbt-msft/dbt-sqlserver/issues/939))
- Snapshots with `hard_deletes: new_record` now close the delete marker's `dbt_valid_to` when a deleted key returns, instead of leaving two rows with `dbt_valid_to` null. ([#941](https://github.com/dbt-msft/dbt-sqlserver/issues/941))
- Snapshots with `hard_deletes: new_record` can add a source column again; the deletion record reads columns the target does not have yet from the source, so the staging query compiles and the marker's new column is NULL. ([#943](https://github.com/dbt-msft/dbt-sqlserver/issues/943))
- A view build no longer fails when the skip pre-check loses a lock: if SQL Server picks the catalog read as a deadlock victim or it hits the session's `LOCK_TIMEOUT`, the view rebuilds instead.
- Fix a unit test that errors leaving its `__dbt_tmp` fixture table behind, and its comparison views too when `dbt_sqlserver_use_dbt_transactions` is off.
- Stop reporting a SQL Server warning as the reason a model failed. When warning 8153, *Null value is eliminated by an aggregate*, and an error are both raised inside a nested batch - `EXEC()`, `sp_executesql` or a stored procedure - `pyodbc` and `mssql-python` raise only the warning and discard the error. The adapter now says the real error was masked and how to find it, and still includes the warning text.
- `full_refresh_build: prebuilt` now applies masks to the empty table before its clustered index and the load, so a mask on a clustered-index key column no longer fails a fresh build or full refresh. A mask that is refused now rolls back the create and leaves no table, where it left a loaded, unmasked one; the previous table is not restored, and the next run rebuilds it.

#### Under the hood

- An unchanged view compiles its body only when an object under it was modified since the view was written, instead of on every run. `sys.objects.modify_date` is the watermark, walked through `sys.sql_expression_dependencies`; unresolved, cross-database, linked-server, synonym, encrypted and other-database system view references still compile as before. No state is stored and a quiet run does not touch `modify_date`.


### v1.12.3

#### Behavior changes

- `date_trunc` with `hour`, `minute`, `second` or `millisecond` returns a `datetime2` truncated to that unit, as other adapters do. It returned midnight as a `date`, or failed with an overflow. Run a full refresh of incremental models that store these values, to fix old rows and change the column from `date`.

#### Bugfixes

- `SQLServerConnectionManager.cancel()` falls back to the ADBC cursor's `adbc_cancel()` when the cursor exposes no `cancel()`, so interrupting a run with `backend: adbc` now issues the cancel instead of skipping it. The ADBC `mssql` driver 1.8.0 accepts the call without stopping the statement; pyodbc keeps the `cursor.cancel()` path, mssql-python goes through the statement handle, and cancellation stays best-effort. ([#922](https://github.com/dbt-msft/dbt-sqlserver/issues/922))
- Escape the database name in the `pyodbc` and `mssql-python` connection strings, so a name containing `;`, `{` or `}` can no longer add or change connection settings.
- Fix `denies` splitting a principal given as a string, such as `denies={"select": "reporting"}`, into one principal per letter, so the DENY never applied. A string is now one principal, as in `grants`.
- Fix contract columns declared as `money` or `smallmoney` being built as `decimal(18,0)`, which rounded every value to a whole number. They now keep the declared type. An incremental model built with the old type keeps it until a full refresh.
- Fix runs failing when a schema dbt builds into holds a table or view with a 128-character name.
- `SQLServerConnectionManager.cancel()` now stops in-flight statements on the mssql-python backend. mssql-python has no public `Cursor.cancel()` (microsoft/mssql-python#424), so the adapter feature-detects the statement handle's SQLCancel binding, which is the cross-thread cancel the driver itself uses. A public `cancel()` takes over as soon as the driver ships one.
- `date_trunc` with `week` returned the following Monday for a Sunday. It now returns the Monday on or before the date. Incremental models that store weekly values need a full refresh to correct their Sunday rows.

#### Under the hood

- Add `sqlserver__generate_surrogate_key` for `dbt_utils.generate_surrogate_key`. It casts inputs to `varchar(8000)` instead of `dbt.type_string()` (`varchar(max)`), so the key expression no longer forces surrounding joins and aggregates into row mode. Hashes are unchanged, since `sqlserver__hash` already hashes only the first 8,000 bytes. Opt in by adding `dbt` to the `dbt_utils` dispatch search order. ([#912](https://github.com/dbt-msft/dbt-sqlserver/issues/912))
- Fix log lines that printed `%s` and `%r` placeholders instead of their values.
- Fix query timings in the log being rounded to whole seconds.


### v1.12.2

#### Under the hood

- View builds no longer cache a separate plan per view for their catalog lookups. The unchanged-view check and the dependent-view lookup now run through `sp_executesql` with typed parameters, so every view shares one plan. A view build no longer attempts to drop a `__dbt_backup` it never created; that unnecessary drop triggered the dependent-view lookup on every build.


### v1.12.1

#### Bugfixes

- A `table` or `incremental` model that selects an `IDENTITY` column no longer fails with error 8101: the empty intermediate table is created without the `IDENTITY` property, so the load can insert the column's values ([#876](https://github.com/dbt-msft/dbt-sqlserver/issues/876)). ([#876](https://github.com/dbt-msft/dbt-sqlserver/issues/876))
- Fix a snapshot failing to add a new column whose name needs quoting, such as `order` or one containing a space. ([#881](https://github.com/dbt-msft/dbt-sqlserver/issues/881))
- Fix a column type change on an incremental model or snapshot making a `NOT NULL` column nullable. Both the single `ALTER COLUMN` and the four-step rewrite now keep `NOT NULL`. ([#881](https://github.com/dbt-msft/dbt-sqlserver/issues/881))
- Fix `delete+insert` `incremental_predicates` failing when they reference `DBT_INTERNAL_DEST`, the target alias dbt documents. The delete now aliases the target, so a predicate that qualifies a column with the target's table name (`orders.col`, `dbo.orders.col`) no longer binds; use `DBT_INTERNAL_DEST.col` or an unqualified column instead. ([#882](https://github.com/dbt-msft/dbt-sqlserver/issues/882))
- Fix seeds failing on whole numbers beyond `int` or text longer than 8,000 bytes. Those columns are now created as `bigint` (or `numeric(38,0)` beyond `bigint`) and `varchar(max)`; columns that loaded before keep their type. ([#883](https://github.com/dbt-msft/dbt-sqlserver/issues/883))

### v1.12.0

#### Behavior changes

- In generated SQL only, the few macros that hand-formatted `[bracket]` identifiers now use `adapter.quote()`, matching the `"double quoted"` identifiers `{{ relation }}` already rendered, so one statement no longer mixes both styles. Affects `USE` (now via the existing `get_use_database_sql()` helper), `CREATE SCHEMA`, contract column lists, grantees, index/constraint names and generated test view names. Server-side `QUOTENAME()` keeps brackets by design. Visible only if you parse dbt's generated SQL or have custom macros assuming brackets. ([#785](https://github.com/dbt-msft/dbt-sqlserver/issues/785))
- `dbt_sqlserver_use_default_schema_concat` now defaults to `True`: a custom schema is concatenated onto `target.schema` (dbt-core's standard `generate_schema_name` behavior) instead of being used directly. This also matches the behavior dbt-core v2 (Fusion) will ship unconditionally. The `False` (legacy, no prefix) behavior is deprecated and will be removed in a future release; set the flag explicitly to keep it during the deprecation window, or override `sqlserver__generate_schema_name` in your project for a permanent solution. ([#800](https://github.com/dbt-msft/dbt-sqlserver/issues/800))
- `prefer_single_alter_column` now defaults to unset, which widens a column within its type (a longer `varchar`, or `varchar(max)`) with a single `ALTER COLUMN` instead of the four-step rewrite. On SQL Server 2022 that widening is metadata-only (instant on a 2M-row table, against 13 s for the rewrite), atomic, and keeps the column's indexes, default constraint and position, where the rewrite fails on an indexed or defaulted column and moves the column to the end. Other type changes still use the rewrite. Set `prefer_single_alter_column: false` to keep the rewrite for widening too. ([#836](https://github.com/dbt-msft/dbt-sqlserver/issues/836))
- `dbt_sqlserver_use_dbt_transactions` now defaults to `True`: dbt-managed transaction hooks (begin/commit) emit real `BEGIN TRANSACTION` / `COMMIT TRANSACTION` T-SQL instead of no-ops, so a failed model rolls back its own statements instead of leaving a partial result behind on autocommit. The `False` (legacy autocommit) behavior is deprecated and will be removed in a future release.
- `dbt_sqlserver_use_native_string_types` now defaults to `True`: `STRING` maps to `VARCHAR(MAX)`, `NCHAR` to `NCHAR(1)`, and `NVARCHAR` to `NVARCHAR(4000)`, instead of the legacy `VARCHAR(8000)`/`CHAR(1)` mappings. The `False` (legacy) behavior is deprecated and will be removed in a future release.

#### Features

- Ephemeral models are supported, except one that starts with its own `WITH`, which T-SQL can't nest inside a CTE. ([#166](https://github.com/dbt-msft/dbt-sqlserver/issues/166))
- Add a bug report issue template that asks for versions, the database, the backend and a `dbt.log` excerpt. ([#247](https://github.com/dbt-msft/dbt-sqlserver/issues/247))
- Add an experimental `adbc` backend (`backend: adbc`), an alternative to `pyodbc`/`mssql-python` built on [ADBC](https://arrow.apache.org/adbc/) that talks to SQL Server via `go-mssqldb` instead of an ODBC/DB-API bridge. Install with `dbt-sqlserver[adbc]` plus the separate `dbc` CLI-installed driver binary; supports SQL Server (user/password) authentication only for now. See [docs/adbc_backend.md](docs/adbc_backend.md). ([#771](https://github.com/dbt-msft/dbt-sqlserver/issues/771))
- Add Python 3.14 support.
- Add a model-level `denies` config that re-applies object-level `DENY` permissions after each build, diffed against `sys.database_permissions`, so an object DENY survives dbt's drop-and-recreate. A SQL Server object DENY is the only way to carve an exception out of a schema-level GRANT, but it is stored against `object_id` and was silently discarded on every rebuild (every run for a view), leaving a fail-open posture. Shaped like `grants` (`{privilege: [principals]}`); covers `table`, `view`, `incremental` and `snapshot`; emits `DENY`/`REVOKE` only for what changed; warns-and-skips an absent principal; and is a no-op on other adapters. Mirrors the existing `masks` re-application. See the README for details.
- Add the `sqlserver__openquery` macro for safely executing pass-through queries against linked servers, including remote-SQL quote escaping, carriage-return stripping and the SQL Server 8 KB query-length validation. Add a SQL Server best-practices guide covering when to use `OPENQUERY` instead of distributed four-part-name joins.
- Apply Dynamic Data Masking on the `full_refresh_build: prebuilt` rebuild path. `prebuilt` drops and recreates the table, so it now re-applies configured `masks` / `masked_with` like every other build path (previously they were silently lost on each rebuild). Masks are applied after the load but before `create_indexes`, so a mask on a nonclustered-index key column lands before that index exists; a CCI is maskable freely, and a mask on a clustered *rowstore* key column (already built by the prebuilt load) fails with a clear index-key error (recovery: use the default `heap_then_index`).
- Official support for `dbt-core` 1.12. Bump `dbt-core` minimum to `>=1.12.0` and `dbt-adapters` to `>=1.24.5`.

#### Bugfixes

- Fix models failing with `Incorrect syntax near '\'` when the schema name needs delimiters, such as a domain-qualified `domain\user`. The clustered columnstore index name embeds the schema and was emitted as a bare identifier, so the generated DDL did not parse. ([#409](https://github.com/dbt-msft/dbt-sqlserver/issues/409))
- Name the `as_columnstore` index after the final table, not the `__dbt_tmp` build table it is created on. Tables built before this keep their old index name until they are rebuilt. ([#578](https://github.com/dbt-msft/dbt-sqlserver/issues/578))
- Fix identifiers built inside string literals not being quoted, which broke schema names containing a `.` or a `"`. `OBJECT_ID('schema.table')` returns `NULL` rather than erroring for such a name, so the failures were silent: the drop-before-create guards in `create_table_as` treated an existing table as absent (then hit `Msg 2714`), and the mask introspection in `apply_masks` found no columns, so configured masks were never applied. `sp_rename` was affected too, failing the table rename-swap with `No item by the name of ...`. All now pass quoted, qualified names. ([#785](https://github.com/dbt-msft/dbt-sqlserver/issues/785))
- Split `sqlserver__create_table_as` into `sqlserver__get_create_table_stage_sql` (the `USE`, the temp view, and the empty `CREATE`) and `sqlserver__get_create_table_load_sql` (the `INSERT ... WITH (TABLOCK)`, optionally the view drop, and the clustered columnstore index), so a caller can put a transaction boundary between creating a table and loading it — locks are held to commit rather than to end-of-statement, so an empty `CREATE` sharing a transaction with its load holds the new object's `Sch-M` for the whole load. `sqlserver__create_table_as` is now exactly the two halves back to back and remains the entry point for callers that want one batch — the `dml` schema-change rebuild, and `pre_hook_transaction_scope: build` — so the statements they run are unchanged in content and order. The one visible difference is batching: the create and the load previously shared a single `EXEC` literal and now have one each, which shows up in compiled SQL artifacts. ([#819](https://github.com/dbt-msft/dbt-sqlserver/issues/819))
- Fix a failed *first* build of an `incremental` model leaving an empty table behind under the model's real name, which then silently lost data. The fresh-create branch built straight into the target rather than into a `__dbt_tmp` intermediate, so it had neither a rename swap nor the `OBJECT_ID` drop guard (that guard only covers adapter-generated throwaways). Since the build was split into an empty `CREATE` plus a separate `INSERT ... WITH (TABLOCK)` and declines to open the ambient transaction, the two statements commit independently — so a load that failed left the empty `CREATE` committed. dbt's next run then saw a relation that existed and was not a view, took the append/merge branch, and merged that run's window into an empty table: no error was raised, and every row the first build should have loaded was gone. Fresh creates now build into the intermediate and swap, as full refreshes already did, so a failed load leaves no target and the next run does a fresh create. Note the swap means a first build's clustered columnstore index is now named from the intermediate (`<schema>_<model>__dbt_tmp_cci`), matching what a `--full-refresh` has always produced. ([#819](https://github.com/dbt-msft/dbt-sqlserver/issues/819))
- Fix `table_refresh_method: dml` holding a `Sch-M` lock on its scratch table for the whole load, blocking metadata readers in every other session on the database for as long as the model took to build. Two independent causes: the scratch table was built by one fused `SELECT * INTO`, which holds `Sch-M` on the new object from the moment the statement starts until it finishes rather than for the instant of creation; and that build ran inside the materialization's ambient transaction, which held the lock through to the trailing `COMMIT` regardless — so fixing either alone would have changed nothing. `Sch-M` is the one lock mode incompatible with the `Sch-S` lock every metadata reader takes, so any session reading that object's metadata blocked — including database-wide `sys` / `INFORMATION_SCHEMA` scans, a concurrent dbt run's catalog and column lookups, and SSMS's object explorer, none of which asked for the scratch table by name. The scratch table is now created empty *before the in-transaction pre-hooks run* and loaded afterwards by a separate `INSERT ... WITH (TABLOCK)` (still minimally logged, as `SELECT INTO` was), so the create autocommits and releases its lock in an instant while the load — which takes an exclusive table lock, compatible with `Sch-S` — joins a `transaction: true` pre-hook's transaction and keeps rolling back with it. The `DELETE`+`INSERT` swap now commits together with the in-transaction post-hooks, before index reconciliation, masks, grants and `persist_docs`, so the target's exclusive locks no longer span those; the swap itself remains atomic, and index/mask reconciliation reconverges on the next run if it fails. The default `table` build and every other `create_table_as` caller (incremental full refreshes, first builds and temp builds, snapshots) get the same split: the table is created empty and loaded by a separate `INSERT ... WITH (TABLOCK)` rather than by a fused `SELECT * INTO`. On the `table`, `incremental` and `snapshot` materializations the create is staged ahead of the in-transaction pre-hooks and autocommits, so neither the new table's `Sch-M` nor the tmp view's is held through the load — the view is now dropped after the cutover commits, since an uncommitted `DROP VIEW` blocks catalog scans just as an uncommitted `CREATE` does. Because the create commits standalone, a crashed run can leave a `__dbt_tmp` intermediate behind; the existing `OBJECT_ID` guard for adapter-generated throwaways already drops it on the next run rather than failing with `Msg 2714`. ([#819](https://github.com/dbt-msft/dbt-sqlserver/issues/819))
- Fix a failed column widening permanently breaking the model. `alter_column_type`'s four-step rewrite (add `<col>__dbt_alter`, copy, drop the original, rename) commits each step on its own, so a run that failed part way, such as on a full tempdb, left `<col>__dbt_alter` behind and every later run failed on Msg 2705 until the column was dropped by hand. It now drops a leftover `<col>__dbt_alter` before starting, as long as the original column still exists. ([#836](https://github.com/dbt-msft/dbt-sqlserver/issues/836))
- Fix `prefer_single_alter_column` being ignored when an incremental model or snapshot widens a column. Column type expansion runs `alter_column_type` from Python, where the macro sees no model config, so it always took the four-step rewrite. The adapter now passes the model's setting in. ([#836](https://github.com/dbt-msft/dbt-sqlserver/issues/836))
- With `dbt_sqlserver_use_dbt_transactions` on, a unit test no longer leaves an empty `<unit_test>__dbt_tmp` table behind: the adapter commits after dbt-core's `unit` materialization, whose drop of that table otherwise rolled back ([dbt-labs/dbt#16499](https://github.com/dbt-labs/dbt/issues/16499)). ([#874](https://github.com/dbt-msft/dbt-sqlserver/issues/874))
- Add the `pre_hook_transaction_scope` model config (`load` | `build`). Schema resolution — the tmp view and the empty `CREATE` — needs the model SQL to bind, so under the default `load` it runs *before* the in-transaction pre-hooks; a `transaction: true` pre-hook that creates an object the model reads therefore fails at that step with `Invalid object name`. On a `snapshot` the same ordering applies to the `check` strategy's own column-shape query, which runs the snapshot's SQL on every run after the first. Declare that hook `transaction: false` (those run before the stage, and on a snapshot before the strategy resolves) or set `build`, which stages inside the hook's transaction as before — at the cost of holding the new table's `Sch-M` for the whole load. `build` never begins a transaction of its own: with no `transaction: true` pre-hook there is nothing to join, so the create and the load autocommit exactly as under `load`, and a folder-level `+pre_hook_transaction_scope: build` costs nothing on the models underneath it that have no hooks. Both scopes keep a `transaction: true` pre-hook atomic with the load. The config is inert on `full_refresh_build: prebuilt`, whose setup must follow the hooks and which commits them with its in-progress marker regardless; the incremental `--full-refresh` of an existing table likewise commits them with its marker, so neither path can roll a pre-hook back whatever the scope.
- Fix the `sqlserver__openquery` macro to quote linked-server names through `adapter.quote()`, keeping its generated identifier style consistent with the rest of the adapter.
- Make the incremental materialization's trailing `adapter.commit()` explicit about its precondition. `adapter.commit()` raises when no transaction is open, and every branch above it only happened to leave one open — the swap's renames, the `prebuilt` path's trailing load statement, or the append path's `statement('main')`. That is balance by coincidence, and a branch ending on a statement that declines the ambient transaction would break it; `begin_if_closed()` now states the requirement instead, as the `table` materialization already did.
- Move the transaction boundary so a model build no longer holds a `Sch-M` lock across its slow work, completing the [#819](https://github.com/dbt-msft/dbt-sqlserver/issues/819) fix on `table`, `incremental` and `snapshot` alike. The transaction now covers the in-transaction pre-hooks, the load, the cutover, fresh-table masks and the in-transaction post-hooks — the unit a hook declaring `transaction: true` asks to be atomic with — and index creation or reconciliation, grants, denies and `persist_docs` run after it commits, so `sp_rename`'s `Sch-M` on the live table no longer spans the index builds. `full_refresh_build: prebuilt` also no longer reopens the ambient transaction before its load: the clustered design is created on the empty table and the `INSERT` runs autocommitted, where previously the `Sch-M` taken on the live name was held through the load, masks and post-hooks. **Two behaviour changes to be aware of.** In-transaction post-hooks now run *before* index creation on all three materializations (they already ran before grants and `persist_docs`); a post-hook that needs indexes present should declare `transaction: false`, which runs it after the whole tail. And if you create indexes from post-hooks — the idiom that predates the `indexes` config — `drop_unmanaged_indexes: true` will now drop them in the same run on the persisted-table paths, and such an index on a masked column trips the index-key check on SQL Server before 2022. Data masks deliberately stay *inside* the cutover transaction on paths that build a new table, so a mask failure rolls the swap back and the old masked table keeps serving rather than leaving the new one live and exposed. A snapshot's first build now goes through the `__dbt_tmp` intermediate and is renamed into place, as a `table` build does, so a failed first load leaves no empty snapshot table behind for the next run to merge into; its clustered columnstore index is therefore named from the intermediate (`<schema>_<snapshot>__dbt_tmp_cci`). See [docs/transaction_scope.md](docs/transaction_scope.md).
- Stop the adapter's read-only catalog probes opening a dbt-managed transaction. A `call statement(...)` block defaults to `auto_begin=True`, so a probe issued when none is running opens one, even though it only reads. This is not observable in a materialization today — every build path deliberately holds a transaction open across its tail — but it makes the probes a latent hazard for any caller that runs one outside a transaction, and it blocks moving the mask and index reconciliation out of the cutover transaction, since a single probe would silently pull all of the DDL after it back inside (the `Sch-M` window on the live target that [#819](https://github.com/dbt-msft/dbt-sqlserver/issues/819) is about). `get_columns_in_relation`, `get_mask_index_key_columns`, `get_unmaskable_columns`, `get_existing_principals`, `describe_indexes`, and the two macros that are currently unreferenced (`find_references` in `indexes.sql`, `list_nonclustered_rowstore_indexes`) now all pass `auto_begin=False`, as `find_references` in `relation.sql` already did; each still joins a transaction that is already open, so callers that legitimately run inside one are unaffected. A unit test enforces the rule so a new probe cannot reintroduce it.

#### Under the hood

- Replace mypy with [`ty`](https://docs.astral.sh/ty/) for type checking, completing the move to a single Astral toolchain (Ruff for lint and format, `ty` for types). Same scope as before (`dbt/adapters`, unresolvable `dbt.*` imports ignored), configured in `pyproject.toml`. `ty` runs in a new Type check workflow rather than on pre-commit.ci, which blocks the network access it needs. ([#712](https://github.com/dbt-msft/dbt-sqlserver/issues/712))
- Identifier quoting escapes an embedded `"` by doubling it (`ab"cd` → `"ab""cd"`), in both `adapter.quote()` and relation rendering (`SQLServerRelation.quoted`). Needed twice over: a `"` requires no escaping inside `[brackets]` but does inside double quotes, so the delimiter change above would otherwise have rejected names the adapter previously accepted; and the string-literal fix above renders identifiers through the relation, so a schema containing a `"` depends on it. ([#785](https://github.com/dbt-msft/dbt-sqlserver/issues/785))
- `get_column_schema_from_query` now reads a CTE-headed query's shape with `sys.dm_exec_describe_first_result_set` instead of executing it. Such queries cannot be wrapped as `select * from (...) where 1 = 0`, so they previously ran in full - a snapshot executed its whole staging query once for the probe and again to build the staging table, and a contract-enforced model ran twice per build. Describing compiles without scanning, so the cost no longer tracks data volume. Reported column names and types are unchanged: the describe path is mapped back onto the coarser names reading `cursor.description` produces, and falls back to executing whenever it cannot guarantee that (the `adbc` backend, a type outside the mapping, or a query the describe cannot handle). The Python class behind a column is the driver's choice rather than SQL Server's, and the backends do not agree on all of them - `mssql-python` decodes `uniqueidentifier`, `datetimeoffset` and `sql_variant` into richer types than `pyodbc` does - so the mapping follows the backend in use, and `datetimeoffset` on `pyodbc` (whose class depends on when the `-155` output converter was registered) falls back to executing.

### v1.11.2

#### Features

- Add `AGENTS.md` with contributor and agent conventions. ([#848](https://github.com/dbt-msft/dbt-sqlserver/issues/848))
- Add a PR template that asks for verification details. ([#849](https://github.com/dbt-msft/dbt-sqlserver/issues/849))
- Collect changelog entries as towncrier fragments in `changes/`. ([#854](https://github.com/dbt-msft/dbt-sqlserver/issues/854))
- Add `sqlserver__array_append`, built on `JSON_MODIFY`, so `dbt.array_append` works with `array_construct` instead of emitting an `array_append(...)` call SQL Server rejects. ([#861](https://github.com/dbt-msft/dbt-sqlserver/issues/861))

#### Bugfixes

- Fix `primary_key`, `foreign_key`, `unique` and `check` constraints declared in a contract-enforced model's yaml never reaching the database - only `not_null` was ever emitted. `render_column_constraint` returned an empty string for every other type, and `sqlserver__build_model_constraints`, which its docstring pointed at as the place those were applied instead, was defined but called from nowhere, so model-level constraints were dropped outright. Column-level constraints now render inline in the `CREATE TABLE` column list, and model-level constraints render there too when they carry no `name:`. A model-level constraint *with* a `name:` is applied by `ALTER TABLE ... ADD CONSTRAINT` once the build has swapped the new table in and dropped the old one, which is the first point at which that name is free: SQL Server scopes constraint names per schema (unlike index names, which are scoped per table), so emitting a name inline would collide with the table being replaced on every rebuild after the first. A `name:` on a *column-level* constraint is ignored with a warning pointing at the model-level form. `PRIMARY KEY` and `UNIQUE` default to `NONCLUSTERED` so they can coexist with the clustered columnstore index built for `as_columnstore` (the default); declare `expression: clustered` on the constraint to override that. Foreign keys accept both the `to:` / `to_columns:` form and the older free-text `expression:` form - previously only the latter was matched, so even a wired-up model constraint using `to:` would have been silently discarded. Any other `expression` on a `primary_key` or `unique` now fails the run with *Invalid expression* before the table is built, since that position accepts nothing else in T-SQL. Note that a foreign key pointing at a model makes that model's rebuild fail with `Msg 3726` while the swap's backup table is dropped; the shipped `drop_fk_constraints()` macro as a `pre_hook` on the referenced model is the way out, at the cost of the key being absent until the child's next build - see the README's foreign-key section. ([#579](https://github.com/dbt-msft/dbt-sqlserver/issues/579))
- Fix a `view` model whose SQL text is unchanged (and so skips its `CREATE`/`ALTER`) going stale when something it reads changes shape - a referenced table or view gaining, losing or reordering columns, or changing a column's data type. SQL Server derives a view's column metadata - names, positions and types, including the expansion of an unqualified `select *` - at `CREATE`/`ALTER VIEW` time and caches it; skipping that statement left the cache silently out of sync with the objects the view reads, so it kept reporting the old shape under the old names and positions even though every dbt run reported success. A child view, for instance, went on reporting `varchar` after its parent view's column became `int`. The skip path now runs `sp_refreshview` against the view instead of a no-op, which re-derives that metadata from the current state of its sources without reissuing the `CREATE`; because dbt builds a view only after everything it depends on, a parent's change is already in place by the time the child refreshes. The refresh carries the model's database as a `USE` prefix, so a cross-database view model refreshes the intended object rather than erroring on a name that does not resolve in the connection's current database. The refresh runs only when the cached metadata differs from what the view's body resolves to, so `sys.objects.modify_date` still separates a skipped run from a rebuild. ([#838](https://github.com/dbt-msft/dbt-sqlserver/issues/838))
- Fix concurrent `CREATE SCHEMA` failing with `Msg 2714` (`There is already an object named '<schema>'`) under `threads > 1` or parallel runs. Schema creation in `create_schema`, `create_schema_with_authorization`, data tests and unit tests is now serialized behind an `sp_getapplock`, and schema names containing an apostrophe no longer break the statement. ([#839](https://github.com/dbt-msft/dbt-sqlserver/issues/839))
- Stop each adapter init from growing dbt-adapters' shared behavior flag list, which slowed long-lived processes such as `dbtRunner` and pytest-xdist workers. ([#855](https://github.com/dbt-msft/dbt-sqlserver/issues/855))
- With `dbt_sqlserver_use_dbt_transactions` on, `dbt run-operation` no longer silently rolls back a macro's `statement()` writes: the adapter commits when the operation finishes cleanly, as a stopgap for [dbt-labs/dbt#16434](https://github.com/dbt-labs/dbt/issues/16434). A failed macro still rolls back. ([#862](https://github.com/dbt-msft/dbt-sqlserver/issues/862))
- Fix a `check` snapshot with a `check_cols` list failing on its second run when its SQL starts with `WITH`, including every snapshot that selects from an ephemeral model. ([#865](https://github.com/dbt-msft/dbt-sqlserver/issues/865))
- Apply named model constraints on every build path rather than only on the build that creates the table. Each `ALTER TABLE ... ADD CONSTRAINT` is now guarded on the name already being present on the table, so a constraint added to an existing `incremental` model (or to a model using `table_refresh_method: dml`) lands on its next run instead of silently doing nothing until `--full-refresh`. A constraint whose *definition* changes under an unchanged name is still not detected - a constraint name, unlike a `dbt_idx_` index name, is not a hash of its definition - and needs `--full-refresh`; see the README.
- Fix a CTE-headed model failing with `Attempt to use a closed connection` instead of its real error. Such a query has its shape read by describing it rather than executing it, and that describe used `sp_describe_first_result_set`, which raises when it cannot describe a query. Handling a raised error closes the connection, so the fallback that then executed the query failed on the closed handle, and the real error survived only at debug level in `logs/dbt.log`. Two things hit this: a model referencing a column or object that does not exist upstream (`Msg 207`/`208`), which to anyone reading a scheduler's task log looked like a network fault; and a query the procedure declines to describe but which executes fine, such as one run with `SET STATISTICS XML ON` (`Msg 11541`), which never got its fallback at all. The describe now uses `sys.dm_exec_describe_first_result_set`, which reports the same failures as rows instead of raising, so the connection stays open: a declined query executes as intended, and a query that does not compile fails executing, at no cost, with its own error. Affects contract-enforced models and snapshot staging queries on every materialization.
- Fix a model with `table_refresh_method: dml` losing its clustered columnstore index - and, under an enforced contract, its constraints and `NOT NULL`s as well - the first time its schema changed. That path builds a scratch table and, when the columns no longer match, renames it into position; the scratch was built with `SELECT * INTO`, which copies no index and no constraint and infers nullability from the query rather than from the contract, and `create_indexes` only builds what the `indexes` config names, never the `as_columnstore` CCI. So the model came back stripped and stayed that way, since every later run matched the new schema and took the DELETE+INSERT path. That branch now rebuilds the scratch table through `create_table_as` - the way every other build path in the adapter creates a table - which carries the full column DDL and the columnstore index across the swap. On a schema-change run - and only there - that costs a second execution of the model's SQL (once for the `SELECT ... INTO` schema probe, once for the rebuild) and one extra columnstore build. The rebuild bulk-loads the same way the model would on any other build path - `SELECT ... INTO` for an ordinary model, `CREATE TABLE` plus `INSERT ... WITH (TABLOCK)` under an enforced contract - so it gives up no minimal logging to do it. Steady-state refreshes are unchanged. A table already stripped by this bug is not repaired by upgrading: its schema still matches, so it stays on the DELETE+INSERT path, and index reconciliation protects an existing columnstore index without ever creating a missing one. To rebuild it, temporarily set `full_refresh_build: prebuilt` and run with `--full-refresh`.
- Fix an incremental `--full-refresh` intermittently failing with `Msg 15135` (*Object is invalid. Extended properties are not permitted on '<schema>.<table>', or the object does not exist*) on a table that plainly exists, before any rebuild work. The in-progress marker resolved its object by two-part name without selecting the model's database first, so it read whichever database the connection was last left on; off-database `OBJECT_ID` returns `NULL`, which both satisfies the `if not exists` guard and makes `sp_addextendedproperty` reject the same name, so the statement cannot succeed - and a retry that finds the connection elsewhere does. `sqlserver__assert_no_incomplete_full_refresh` shared the defect but had no proc to fail it: its count came back `0`, read as *no marker*, so the check that refuses an append onto a half-built table could permit one. Both statements now emit `USE <database>`, pass quoted, qualified names to `OBJECT_ID`, and pin the `sys.extended_properties` lookup to `class = 1 and minor_id = 0`.

### v1.11.1

#### Bugfixes

- Fix a `view` model silently skipping a rebuild when text was removed from the *start* of its body (e.g. deleting a leading comment or CTE). The skip test compared the stored definition against the model with `endswith()`, so any edit whose new body was a tail of the old one looked unchanged: `dbt run` reported `PASS` but the change never reached the database, and `--full-refresh` did not fix it. The header (`CREATE [OR ALTER] VIEW <name> AS`) is now split off at its separating ` AS ` and the body compared exactly. The comparison also no longer lowercases or strips whitespace, both of which made genuinely different bodies (a string literal differing only in case, or any literal containing spaces) compare equal; where the definition cannot be parsed with certainty the view is rebuilt rather than skipped. [#807](https://github.com/dbt-msft/dbt-sqlserver/issues/807)
- Fix snapshots failing on their second and later runs with `Invalid object name '..._dbt_tmp'`, and contract-enforced models silently losing their in-transaction `pre_hook` writes. `get_column_schema_from_query` reads a query's column shape by executing it, then returned without fetching the rows or closing the cursor. Closing a cursor whose result set the server is still producing makes the driver cancel the request, and SQL Server answers that cancel by rolling back the open transaction, since every connection runs `SET XACT_ABORT ON` (#718). Nothing is raised for any of it, so the snapshot lost the staging table it had just built and failed against it a statement later. The probe now drains and closes its cursor, as does the row-count probe in `expand_column_types`. Only queries opening with a CTE were affected - anything else is wrapped as `select * from (...) where 1 = 0` by `sqlserver__get_empty_subquery_sql` and returns no rows - which is why snapshot staging queries (`with snapshot_query as ...`, both `check` and `timestamp` strategies) and CTE-headed contract models were the ones that broke. A CTE-headed probe is now also described with `sp_describe_first_result_set` rather than executed, so it no longer runs its query twice per build. [#809](https://github.com/dbt-msft/dbt-sqlserver/issues/809)

### v1.11.0

#### Features

- Official support for `dbt-core` 1.11.
- Add support for the `function` resource type introduced in `dbt-core` 1.11: SQL scalar UDFs are created via `CREATE OR ALTER FUNCTION`, with support for typed arguments, default argument values, grants and `persist_docs`. Python UDFs and UDAFs are not supported on SQL Server and error with a clear message; a `volatility` config is accepted but warned on and ignored, since SQL Server has no volatility specifier.
- Add `full_refresh_build` model config: `prebuilt` rebuilds the table in place - drop the old table, recreate it empty with its clustered design (the `as_columnstore` CCI or the clustered index from `indexes`), then bulk-load via `INSERT WITH (TABLOCK)`. No intermediate copy or rename swap, so peak rebuild disk is ~1x instead of 2x plus the uncompressed-heap overshoot. Default `heap_then_index` is unchanged.
- `prebuilt` applies only under `--full-refresh` and on first builds; normal runs keep the configured refresh (swap build, or DML delete+insert) so live tables stay in place and visible. Rowstore models without a clustered index in `indexes` load in place as a heap.
- Under `--full-refresh`, `prebuilt` takes precedence over `table_refresh_method: dml`: a fully-logged whole-table DELETE+INSERT is the wrong tool for a rebuild, and preserving the table would also preserve a physical design the rebuild is meant to replace.
- `prebuilt` trade-off, by design: during a rebuild the target is empty/loading with no backup copy; a failed rebuild leaves an empty or partial table (recovery: rerun with `--full-refresh`).
- `prebuilt` drops the table before rebuilding, so `{{ this }}` self-references must be guarded by `{% if is_incremental() %}` (false during rebuilds); models with unguarded self-references must keep the default `heap_then_index`. The adapter detects an unguarded self-reference in the compiled SQL and fails the rebuild before anything is dropped.
- Incremental full refreshes (both build methods) now mark the target with a `dbt_full_refresh_incomplete` extended property until they complete: a normal incremental run over a table whose last full refresh failed errors with instructions to rerun `--full-refresh`, instead of silently appending onto stale, empty or partial data. The `prebuilt` index config is also validated before the old table is dropped.
- `prebuilt` is now robust to a stale relation cache. The in-place create drops any physical target via an `OBJECT_ID` guard before recreating it, so a build no longer fails with `Msg 2714` when a table exists in the database but is absent from dbt's cache (e.g. created by an orphaned/concurrent writer after the run's cache snapshot). The rebuilt relation is also registered back into dbt's cache (`cache_added`) so the cache stays in sync after a raw-SQL prebuilt create.

#### Bugfixes

- Fix `dbt_sqlserver_use_dbt_transactions: True` (opt-in in 1.11, the default from 1.12) breaking two things that assumed the old autocommit-per-statement behavior: building an index with `build_options: {online: true}` or `{resumable: true}` on a fresh table or `table_refresh_method`'s rename-swap path (SQL Server rejects `RESUMABLE` inside a user transaction outright — `create_indexes` didn't split these out the way index reconciliation already did); and the `dbt_full_refresh_incomplete` crash marker on `full_refresh_build=prebuilt` and incremental full refreshes, which previously rode the same ambient transaction as the rebuild it's meant to survive, so a real failure mid-rebuild rolled the marker back along with everything else instead of leaving it in place to block the next normal run.
- Fix concurrent incremental models deadlocking (error 1205) at `threads` > 1 with `dbt_sqlserver_use_dbt_transactions: True` (opt-in in 1.11, the default from 1.12). The temp-relation build — `CREATE OR ALTER VIEW …__dbt_tmp_vw`, `SELECT * INTO …__dbt_tmp`, `DROP VIEW` — is all system-catalog DDL, and it was running inside the materialization's ambient transaction, so its exclusive `sys.sysschobjs` key locks were held until commit while a second worker's name resolution asked for shared locks on the same rows. Nothing in that build needs a transaction (the relation is throwaway); it was being opened accidentally, by a read-only catalog lookup that used `statement()`'s default `auto_begin=True`. The temp build and the fresh-create/full-refresh `create_table_as` batch now autocommit statement by statement and release their catalog locks as they go, while the incremental strategy DML stays transactional through to `adapter.commit()` as before. Pre-hook rollback semantics are unchanged: nothing is committed early, dbt only declines to open a transaction for a read. Because the temp build now commits standalone, a crashed run can leave a `__dbt_tmp` table behind, so the `SELECT * INTO` path drops adapter-generated throwaways first instead of failing the next run with `Msg 2714`; a fresh create of a real target still surfaces `Msg 2714` rather than silently destroying an object dbt does not know about.
- Fix `drop_all_indexes_on_table()` and its component macros (`drop_pk_constraints()`, `drop_fk_constraints()`, `drop_xml_indexes()`, `drop_spatial_indexes()`) matching tables by name only. A post-hook on a model dropped the primary key, inbound foreign keys, and XML/spatial indexes of every same-named table in *other* schemas of the same database. All four now filter on the model's schema as well. Identifiers in the generated dynamic SQL are also wrapped in `QUOTENAME()`.
- Fix `drop_fk_constraints()` (and therefore `drop_pk_constraints()` / `drop_all_indexes_on_table()`) only dropping the foreign keys *pointing at* the model's table, never the ones the table itself declares. An outbound key survived the macro and kept blocking a truncate or rebuild of the table it referenced. Both directions are now dropped, still scoped to the model's own schema. [#632](https://github.com/dbt-msft/dbt-sqlserver/issues/632)
- Apply the existing `information_schema_hints()` (`with (nolock)`) to the read-only catalog lookups that were missing it: `get_relation_last_modified` (reached by `dbt source freshness` on a source with no `loaded_at_field`), the foreign-key and primary-key introspection in `drop_fk_constraints` / `drop_pk_constraints` / `drop_fk_references`, `list_nonclustered_rowstore_indexes`, and `find_references`. SQL Server holds transaction-scoped exclusive locks on the system catalog for the duration of any `CREATE`/`ALTER`/`DROP`, so an un-hinted catalog read from dbt waits on every other writer in the database — a second dbt project, an ETL tool, a DBA mid-deployment — and since the default `LOCK_TIMEOUT` is `-1` it waits indefinitely, with dbt appearing to hang and no error. Catalog reads that act as correctness guards rather than discovery (the schema-exists check before `CREATE SCHEMA`, the principal-exists check in `apply_grants`, and the `dbt_full_refresh_incomplete` extended-property marker) are deliberately left un-hinted, since a dirty read there would weaken the guard.
- **Behavior change:** `SET XACT_ABORT ON` is now a session-level default on every connection the adapter opens, fixing silent, committed data loss on the DML table refresh path (and any other multi-statement batch): a mid-batch run-time error (e.g. a `NOT NULL`/constraint violation on the swap `INSERT`) previously aborted only the failing statement, not the batch, so a trailing `COMMIT` could still commit a partial result — most notably an emptied target after the `DELETE` succeeded and the `INSERT` failed. This is on by default starting in this release; opt out per profile with `xact_abort: false` if you rely on continue-on-error batch semantics in custom hooks. [#718](https://github.com/dbt-msft/dbt-sqlserver/issues/718)

#### Under the hood

- The `requires-python` floor is Python 3.10 (soft-installable), but CI and development tooling target Python 3.11+ only. [#758](https://github.com/dbt-msft/dbt-sqlserver/issues/758)
- Bump `dbt-adapters` to `>=1.24.1` and `dbt-tests-adapter` to `>=1.20.0`.
- Replace Black with Ruff's formatter for code formatting.
- devcontainer: install the `dev` dependency group explicitly in `setup_env`, fixing a setup where dev-only tooling was missing from the container.
- Remove the dead `empty` behavior flag: it was defined in `_behavior_flags` but had zero references anywhere in the codebase.

### v1.10.1

#### Features

- Add column-level Dynamic Data Masking (DDM). Declare masks via a first-class `masked_with:` column property in schema YAML or a model-level `masks` ({column: function}) config (which merges key-wise across `dbt_project.yml`, `.yml` and in-file `config()`), and the adapter (re)applies them on every build so they survive full-refresh rebuilds. Diffs against `sys.masked_columns` and emits only changed `ADD`/`MASKED WITH`/`DROP MASKED` DDL — the function comparison folds syntactic spacing/case (which SQL Server reformats) but preserves the `partial()` padding literal verbatim, so a whitespace- or case-only padding change (e.g. `"XX"` → `"X X"`) is still applied; column-level wins over model-level (warned); `masked_with: null` opts a column out of an inherited default; unknown columns are skipped with a warning; unmaskable column types error. Applies to `table`/`incremental`/`snapshot` base tables only (not views or seeds), and masks are applied before index creation so masked index-key columns work on fresh builds. Requires SQL Server 2016+.
- Add Postgres-style `indexes` model config for tables, incrementals, seeds and snapshots, covering most `CREATE INDEX` options. [#535](https://github.com/dbt-msft/dbt-sqlserver/issues/535)
- Index names are deterministic definition hashes (`dbt_idx_` prefix); creation is idempotent and unchanged definitions are never rebuilt.
- Reconcile indexes against the config on incremental, DML-refresh and snapshot runs, applied as one atomic batch. Constraint-backing, legacy post-hook and `as_columnstore` indexes are never dropped.
- Index introspection reads the catalog lock-free throughout (`NOLOCK` on every `sys` view, not just `sys.indexes`), so it no longer queues behind concurrent index DDL.
- Add `drop_unmanaged_indexes` config (`false` (default) / `warn` / `true`) for indexes dbt didn't create.
- Validate cross-index config conflicts (multiple clustered indexes, clustered vs `as_columnstore`).
- Document the minimum supported SQL Server version (2017). Partitioning, `XML_COMPRESSION` and ordered columnstore are not yet expressible in the `indexes` config.
- Add SQL Server 2025 to the integration-test matrix (pyodbc and `mssql-python` backends, ODBC Driver 18) and document it as a supported version.
- Add `dbt_sqlserver_enable_safe_type_expansion` behaviour flag to allow safe column type widening during schema expansion: `varchar` → `nvarchar`, integer family promotions (`bit` → `tinyint` → `smallint` → `int` → `bigint`), and `numeric`/`decimal` precision/scale upgrades. Gated by the per-model `column_type_expansion_max_rows` config (default 1,000,000 rows). [#699](https://github.com/dbt-msft/dbt-sqlserver/issues/699).
- Add `prefer_single_alter_column` model config to use a single `ALTER COLUMN` statement instead of the add+update+drop+rename pattern when altering column types on tables.
- Add `string_type_instance()` to preserve the NVARCHAR/NCHAR type family during column expansion, fixing incorrect promotion of NVARCHAR/NCHAR to VARCHAR.
- Restrict `is_integer()` detection to SQL Server integer types, including `tinyint` and `bit`, and remove PostgreSQL-only integer aliases.
- Add `dbt_sqlserver_use_dbt_transactions` flag for proper T-SQL `BEGIN TRAN`/`COMMIT`/`ROLLBACK` transaction handling. When enabled, operations use real server-side transactions instead of the default autocommit mode. [#708](https://github.com/dbt-msft/dbt-sqlserver/issues/708)
- Implement relation and column comment persistence via `persist_docs`. [#289](https://github.com/dbt-msft/dbt-sqlserver/issues/289)
- Add optional `mssql-python` connection backend alongside the default `pyodbc` backend. [#681](https://github.com/dbt-msft/dbt-sqlserver/issues/681)

#### Bugfixes

- Fix `rows_affected` reporting zero for delete+insert incremental models by suppressing the DELETE row-count token before restoring `NOCOUNT` for the INSERT. [#583](https://github.com/dbt-msft/dbt-sqlserver/issues/583)
- Fix unit tests with empty fixtures (`rows: []`) generating invalid `limit 0` syntax; emit `top 0` instead. Also fix `get_columns_in_query()` for queries starting with a CTE, which broke unit tests with an empty `expect` block; such queries are now described via `sp_describe_first_result_set` instead of being executed. [#698](https://github.com/dbt-msft/dbt-sqlserver/issues/698)
- Fix catalog generation for NVARCHAR/NCHAR columns: use `user_type_id` instead of `system_type_id` in catalog.sql, preventing them from appearing as `SYSNAME` in `dbt docs`. [#637](https://github.com/dbt-msft/dbt-sqlserver/issues/637)
- Fix `varchar(max)` / `nvarchar(max)` columns being incorrectly treated as size `-1` during type expansion, preventing `varchar(max)` → `varchar(100)` narrowing and properly allowing `varchar(100)` → `varchar(max)` expansion.
- Fix seed table ingestion of empty numeric cells by inlining `null` literals instead of binding parameters. [#425](https://github.com/dbt-msft/dbt-sqlserver/issues/425)
- Guard `run_hooks` commit with `@@trancount` check for autocommit safety when running post-hooks. [#444](https://github.com/dbt-msft/dbt-sqlserver/issues/444)
- Fix `columnstore IF EXISTS` guard to check `object_id('schema.table')` correctly.
- Gate the `optimize_for_sequential_key` and `resumable` index options on the detected engine version: they require SQL Server 2019+, so on 2017/2016 the index is now built without them (with a warning) instead of failing with "is not a recognized CREATE INDEX option".
- Fix index reconciliation for wide tables and clustered columnstore indexes: cast aggregated column names to `nvarchar(max)` to avoid `STRING_AGG` error 9829, and skip column aggregation for clustered columnstore indexes, which have no key columns and are matched by name/type only. [#735](https://github.com/dbt-msft/dbt-sqlserver/issues/735)
- Fix `add_query` retry handling to honor the configured retry count and avoid a retry-event crash. [#730](https://github.com/dbt-msft/dbt-sqlserver/pull/730)
- Escape closing braces in pyodbc connection-string values so credentials and other values containing `}` are parsed correctly. [#734](https://github.com/dbt-msft/dbt-sqlserver/pull/734)
- Cancel the in-flight cursor when dbt cancels an open SQL Server query, with best-effort handling when cancellation is unsupported or the statement has already completed. [#733](https://github.com/dbt-msft/dbt-sqlserver/pull/733)
- Apply `query_options` / `query_options_raw` (and the `LABEL` query tag) on the `table_refresh_method: dml` path. Both the scratch-build `SELECT ... INTO` and the swap `INSERT ... SELECT` now emit the `OPTION (...)` clause, matching `create_table_as`; previously they were silently dropped on every steady-state DML refresh.
- Escape single quotes in `query_tag` before building `OPTION (LABEL)` clause.
- Map Python `float` to SQL Server `float`, not `bigint`.
- Set default port to `1433` (instead of Postgres `5432`) in `dbt init` profile template.
- Make `drop_schema_name` usable again. [#563](https://github.com/dbt-msft/dbt-sqlserver/issues/563)
- Raise `DbtRuntimeError` instead of `ValueError` for missing access token.

#### Under the hood

- Consolidate linting tooling (isort, flake8, pycln, absolufy-imports) into Ruff. [#707](https://github.com/dbt-msft/dbt-sqlserver/issues/707)
- Drop Python 3.9 from publish-docker CI matrix.
- Remove dead clone macro and unused view scaffolding variable.
- Standardise devcontainer ODBC environment setup. [#722](https://github.com/dbt-msft/dbt-sqlserver/issues/722)
- Disable dbt telemetry and version check in test environment.
- Add `pytest-cov` and fix dead `from_dict` override found by coverage.
- Bump pip and GitHub Actions dependencies.

### v1.10.0

#### Features

- Official support for `dbt-core` 1.10.
- Add `query_options` / `query_options_raw` model configs for emitting SQL Server `OPTION` clauses on table, incremental (delete+insert / microbatch), snapshot, and unit_test materializations. See https://github.com/dbt-msft/dbt-sqlserver/issues/613.
- `get_query_options()` is the new extension point for customising the emitted `OPTION` clause.
- Add DML table refresh support for table materializations.
- Add opt-in native string type mappings via a behaviour flag.
- Add default schema concatenation flag support and update the documentation.
- Enable SQL Server limited-relation no-alias behavior by default.
- Support catalog generation across multiple databases. [#603](https://github.com/dbt-msft/dbt-sqlserver/issues/603)
- Fix view rematerialization when a view already exists, including preserving grants and avoiding unnecessary rebuilds. [#610](https://github.com/dbt-msft/dbt-sqlserver/issues/610)

#### Bugfixes

- Fix reserved-keyword quoting in table-create `DROP VIEW` handling.
- Fix CTE detection in empty-subquery wrapping when leading comments are present.
- Fix snapshot meta column name overrides on a second run.
- Fix connection-string port handling regressions.
- Fix `TABLOCK` interaction with contract-enforced inserts and `query_options`.
- Fix `get_view_definition()` escaping for `]` characters.
- Make the highest-frequency catalog queries sargable so they seek instead of scan. [#686](https://github.com/dbt-msft/dbt-sqlserver/issues/686)

#### Under the hood

- Drop Python 3.9 support; this release targets Python 3.10 and newer.
- Adopt standard `pyproject.toml`/PEP 621 packaging metadata for source installs and downloads.

#### Migration note

- `apply_label()` is preserved as a callable alias (emits LABEL only) in case you use it in your own project but is no longer called by adapter macros. Projects that override `apply_label()` to customise the OPTION clause must override `get_query_options()` instead.

### v1.9.2

- Add default schema concatenation flag support and update the documentation. See PR #685.

### v1.9.1

- Removes the dependency on `dbt-fabric`.

### v1.9.0

- Update to support `dbt-core` 1.9.
- Remove Python 3.8 from official support.

### v1.8.7

- Bump version for release 1.8.7.

### v1.8.6

- Bump version for release 1.8.6.

### v1.8.5

- Fix broken imports from Fabric.

### v1.8.4

- Minor fix to tests with CTEs which do not start on first line. https://github.com/dbt-msft/dbt-sqlserver/issues/560

### v1.8.3

- Minor fix in no lock behaviour https://github.com/dbt-msft/dbt-sqlserver/pull/557

### v1.8.2

- Restores no lock behaviour from 1.4.2

### v1.8.1

- Fixes problem where databases with dashes are rendered properly

### v1.8.0

Updates dbt-sqlserver to support dbt 1.8.

Notable changes

- Adopts `dbt-common` and `dbt-adapters` as the upstream, in line with dbt projects.
- Implements the majority of the tests from the `dbt-test-adapters` project to provide better coverage.
- Implements better testing for `dbt-sqlserver` specific functions, including indexes.
- Realigns to closer to the global project, overriding some fabric specific implementations
- Adds new 1.8 features (and tests), including Unit Tests

Update also fixes a number of regressions related to the fabric adapter and 1.7 releases.
These include

- Proper ALTER syntax for column changes (in both )
  - https://github.com/dbt-msft/dbt-sqlserver/pull/504/files
- Restoring cluster columntables post create on `tables`
  - https://github.com/dbt-msft/dbt-sqlserver/issues/473
- Adds proper constraints to tables and columns
  - https://github.com/dbt-msft/dbt-sqlserver/pull/500

There is a number of other changes as well, which can be found in the 1.8.0rc1, 1.8.0rc2 and 1.8.0 release notes.

While not directly included, credit also to **@ms32035**, **@axellpadilla**, **@gbarrington**, **@tkirschke** and others for their help with testing.

### v1.7.2

Huge thanks to GitHub users **@cody-scott** and **@prescode** for help with this long-awaited update to enable `dbt-core` 1.7.2 compatibility!

Updated to use dbt-fabric as the upstream adapter (https://github.com/dbt-msft/dbt-sqlserver/issues/441#issuecomment-1815837171)[https://github.com/dbt-msft/dbt-sqlserver/issues/441#issuecomment-1815837171] and (https://github.com/microsoft/dbt-fabric/issues/105)[https://github.com/microsoft/dbt-fabric/issues/105]

As the fabric adapter implements the majority of auth and required t-sql, this adapter delegates primarily to SQL auth and SQL Server specific
adaptations (using `SELECT INTO` vs `CREATE TABLE AS`).

Additional major changes pulled from fabric adapter:

- `TIMESTAMP` changing from `DATETIMEOFFSET` to `DATETIME2(6)`
- `STRING` changing from `VARCHAR(MAX)` to `VARCHAR(8000)`

#### Future work to be validated

- Fabric specific items that need further over-rides (clone for example needed overriding)
- Azure Auth elements to be deferred to Fabric, but should be validated
- T-SQL Package to be updated and validated with these changes.
- Integration of newer dbt-core features.

### v1.4.3

Another minor release to follow up on the 1.4 releases.

Replacing the usage of the `dm_sql_referencing_entities` stored procedure with a query to `sys.sql_expression_dependencies` for better compatibility with child adapters.

### v1.4.2

Minor release to follow up on 1.4.1 and 1.4.0.

Adding `nolock` to information_schema and sys tables/views can be overridden with the dispatched `information_schema_hints` macro. This is required for adapters inheriting from this one.

### v1.4.1

This is a minor release following up on 1.4.0 with fixes for long outstanding issues.
Contributors to this release are [@cbini](https://github.com/cbini), [@rlshuhart](https://github.com/rlshuhart), [@jacobm001](https://github.com/jacobm001), [@baldwicc](https://github.com/baldwicc) and [@sdebruyn](https://github.com/sdebruyn).

#### Features

- Added support for a custom schema owner. You can now add `schema_authorization` (or `schema_auth`) to your profile.
  If you do so, dbt will create schemas with the `authorization` option suffixed by this value.
  If you are authorizing dbt users or service principals on Azure SQL based on an Azure AD group,
  it's recommended to set this value to the name of the group. [#153](https://github.com/dbt-msft/dbt-sqlserver/issues/153) [#382](https://github.com/dbt-msft/dbt-sqlserver/issues/382)
- Documentation: added more information about the permissions which you'll need to grant to run dbt.
- Support for `DATETIMEOFFSET` as type to be used in dbt source freshness tests. [#254](https://github.com/dbt-msft/dbt-sqlserver/issues/254) [#346](https://github.com/dbt-msft/dbt-sqlserver/issues/346)
- Added 2 options related to timeouts to the profile: `login_timeout` and `query_timeout`.
  The default values are `0` (no timeout). [#162](https://github.com/dbt-msft/dbt-sqlserver/issues/162) [#395](https://github.com/dbt-msft/dbt-sqlserver/issues/395)

#### Bugfixes

- Fixed issues with databases with a case-sensitive collation
  and added automated testing for it so that we won't break it again. [#212](https://github.com/dbt-msft/dbt-sqlserver/issues/212) [#391](https://github.com/dbt-msft/dbt-sqlserver/issues/391)
- Index names are now MD5 hashed to avoid running into the maximum amount of characters in index names
  with index with lots of columns with long names. [#317](https://github.com/dbt-msft/dbt-sqlserver/issues/317) [#386](https://github.com/dbt-msft/dbt-sqlserver/issues/386)
- Fixed the batch size calculation for seeds. Seeds will run more efficiently now. [#396](https://github.com/dbt-msft/dbt-sqlserver/issues/396) [#179](https://github.com/dbt-msft/dbt-sqlserver/issues/179) [#210](https://github.com/dbt-msft/dbt-sqlserver/issues/210) [#211](https://github.com/dbt-msft/dbt-sqlserver/issues/211)
- Added `nolock` to queries for all information_schema/sys tables and views.
  dbt runs a lot of queries on these metadata schemas.
  This can often lead to deadlock issues if you are using a high number of threads or dbt processes.
  Adding `nolock` to these queries avoids the deadlocks. [#379](https://github.com/dbt-msft/dbt-sqlserver/issues/379) [#381](https://github.com/dbt-msft/dbt-sqlserver/issues/381)
- Fixed implementation of `{{ hash(...) }}` for null values. [#392](https://github.com/dbt-msft/dbt-sqlserver/issues/392)

#### Under the hood

- Fixed more concurrency issues with automated Azure integration testing.
- Removed extra `__init__.py` files. [#171](https://github.com/dbt-msft/dbt-sqlserver/issues/171) [#202](https://github.com/dbt-msft/dbt-sqlserver/issues/202)
- Added commits to be ignored in git blame for easier blaming. [#385](https://github.com/dbt-msft/dbt-sqlserver/issues/385)

### v1.4.0

- [@Elliot2718](https://github.com/Elliot2718) made their first contribution in https://github.com/dbt-msft/dbt-sqlserver/pull/204
- [@i-j](https://github.com/i-j) made their first contribution in https://github.com/dbt-msft/dbt-sqlserver/pull/345

#### Features

- Support for [dbt-core 1.4](https://github.com/dbt-labs/dbt-core/releases/tag/v1.4.0)
  - [Incremental predicates](https://docs.getdbt.com/docs/build/incremental-models#about-incremental_predicates)
  - Add support for Python 3.11
  - Replace deprecated exception functions
  - Consolidate timestamp macros

#### Bugfixes

- Add `nolock` query hint to several metadata queries to avoid deadlocks by [@Elliot2718](https://github.com/Elliot2718) in https://github.com/dbt-msft/dbt-sqlserver/pull/204
- Rework column metadata retrieval to avoid duplicate results and deadlocks by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/368
- Model removal will now cascade and also drop related views so that views are no longer in a broken state by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/366
- Fixed handling of on_schema_change for incremental models by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/376

#### Under the hood

- Fixed lots of testing concurrency issues
- Added all available tests as of dbt 1.4.6

**Full Changelog**: https://github.com/dbt-msft/dbt-sqlserver/compare/v1.3.1...v1.4.0

<details><summary>PR changelog</summary>
<p>

- Bump pre-commit from 2.20.0 to 3.2.0 by [@dependabot](https://github.com/dependabot) in https://github.com/dbt-msft/dbt-sqlserver/pull/344
- Bump docker/build-push-action from 3.2.0 to 4.0.0 by [@dependabot](https://github.com/dependabot) in https://github.com/dbt-msft/dbt-sqlserver/pull/331
- [pre-commit.ci] pre-commit autoupdate by [@pre-commit-ci](https://github.com/pre-commit-ci) in https://github.com/dbt-msft/dbt-sqlserver/pull/316
- Bump wheel from 0.38.4 to 0.40.0 by [@dependabot](https://github.com/dependabot) in https://github.com/dbt-msft/dbt-sqlserver/pull/343
- Copy for workflow schtuff by [@dataders](https://github.com/dataders) in https://github.com/dbt-msft/dbt-sqlserver/pull/350
- avoid publishing docker from other branches than master by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/351
- bump pre-commit by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/353
- fix pre-commit for python 3.7 by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/354
- use 127.0.0.1 to avoid issues with local testing by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/358
- allow for more flexible local testing with azure auth by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/359
- credit where due by [@dataders](https://github.com/dataders) in https://github.com/dbt-msft/dbt-sqlserver/pull/355
- remove condition for azure testing by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/360
- ignore owner when testing docs in azure by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/365
- impl of information_schema name closer to default by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/367
- Add nolock by [@Elliot2718](https://github.com/Elliot2718) in https://github.com/dbt-msft/dbt-sqlserver/pull/204
- Fix concurrency issues and document create as by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/368
- add debug tests by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/363
- add concurrency test by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/362
- add aliases tests by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/361
- add ephemeral error handling test by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/364
- mark db-wide tests as flaky by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/369
- remove azure max parallel test runs by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/370
- add nolock to more metadata calls to avoid deadlocks by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/374
- add query comment tests by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/375
- add seed tests and add cascade to drop relation by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/366
- make testing faster by running multithreaded by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/372
- add tests for changing relation type by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/373
- [incremental models] add tests, various bugfixes and support for incremental predicates by [@sdebruyn](https://github.com/sdebruyn) in https://github.com/dbt-msft/dbt-sqlserver/pull/376

</p>
</details>

### 1.3.1

####

Minor release to loosen dependency on dbt-core and pyodbc

### v1.3.0

#### Features

- Support for [dbt-core 1.3](https://github.com/dbt-labs/dbt-core/releases/tag/v1.3.0)
  - Python models are currently not supported in this adapter
  - The following cross-db macros are not supported in this adapter: `bool_or`, `array_construct`, `array_concat`, `array_append`

#### Fixes

- The macro `type_boolean` now returns the correct data type (`bit`)

#### Chores

- Update adapter testing framework
- Update dependencies and pre-commit hooks

### v1.2.0

#### Possibly breaking change: connection encryption

For compatibility with MS ODBC Driver 18, the settings `Encrypt` and `TrustServerCertificate` are now always added to the connection string.
These are configured with the keys `encrypt` and `trust_cert` in your profile.
In previous versions, these settings were only added if they were set to `True`.

The new version of the MS ODBC Driver sets `Encrypt` to `True` by default.
The adapter is following this change and also defaults to `True` for `Encrypt`.

The default value for `TrustServerConnection` remains `False` as it would be a security risk otherwise.

This means that connections made with this version of the adapter will now have `Encrypt=Yes` and `TrustServerCertificate=No` set if you are using the default settings.
You should change the settings `encrypt` or `trust_cert` to accommodate for your use case.

#### Features

- Support for [dbt-core 1.2](https://github.com/dbt-labs/dbt-core/releases/tag/v1.2.0)
  - Full support for the new [grants config](https://docs.getdbt.com/reference/resource-configs/grants)
  - New configuration option: `auto_provision_aad_principals` - setting this to `true` will automatically create contained database users linked to Azure AD principals or groups if they don't exist yet when they're being used in grant configs
- Support for MS ODBC Driver 18
- Support automatic retries with new `retries` setting introduced in core
- The correct owner of a table/view is now visible in generated documentation (and in catalog.json)
- A lot of features of dbt-utils & T-SQL utils are now available out-of-the-box in dbt-core and this adapter. A new release of T-SQL utils will follow.
  - Support for all `type_*` macros
  - Support for all [cross-database macros](https://docs.getdbt.com/reference/dbt-jinja-functions/cross-database-macros), except:
  - `bool_or`
  - `listagg` will only work in SQL Server 2017 or newer or the cloud versions. The `limit_num` option is unsupported. `DISTINCT` cannot be used in the measure.

#### Fixes

- In some cases the `TIMESTAMP` would be used as data type instead of `DATETIMEOFFSET`, fixed that

#### Chores

- Update adapter testing framework to 1.2.1
- Update pre-commit, tox, pytest and pre-commit hooks
- Type hinting in connection class
- Automated testing with SQL Server 2017, 2019 and 2022
- Automated testing with MS ODBC 17 and MS ODBC 18

### v1.1.0

See changes included in v1.1.0rc1 below as well

#### Fixes

- [#251](https://github.com/dbt-msft/dbt-sqlserver/pull/251) fix incremental models with arrays for unique keys ([@sdebruyn](https://github.com/sdebruyn) & [@johnnytang24](https://github.com/johnnytang24))
- [#214](https://github.com/dbt-msft/dbt-sqlserver/pull/214) fix for sources with spaces in the names ([@Freia3](https://github.com/Freia3))
- [#238](https://github.com/dbt-msft/dbt-sqlserver/pull/238) fix snapshots breaking when new columns are added ([@jakemcaferty](https://github.com/jakemcaferty))

#### Chores

- [#249](https://github.com/dbt-msft/dbt-sqlserver/pull/249) & [#250](https://github.com/dbt-msft/dbt-sqlserver/pull/251) add Python 3.10 to automated testing ([@sdebruyn](https://github.com/sdebruyn))
- [#248](https://github.com/dbt-msft/dbt-sqlserver/pull/248) update all documentation, README and include on dbt docs ([@sdebruyn](https://github.com/sdebruyn))
- [#252](https://github.com/dbt-msft/dbt-sqlserver/pull/252) add automated test for [#214](https://github.com/dbt-msft/dbt-sqlserver/pull/214) ([@sdebruyn](https://github.com/sdebruyn))

### v1.1.0.rc1

#### Features

- update to dbt 1.1

#### Fixes

- [#194](https://github.com/dbt-msft/dbt-sqlserver/pull/194) uppercased information_schema ([@TrololoLi](https://github.com/TrololoLi))
- [#215](https://github.com/dbt-msft/dbt-sqlserver/pull/215) Escape schema names so they can contain strange characters ([@johnf](https://github.com/johnf))

#### Chores

- Documentation on how to contribute to the adapter
- Automatic release process by adding a new tag
- Consistent code style with pre-commit
- [#201](https://github.com/dbt-msft/dbt-sqlserver/pull/201) use new dbt 1.0 logger ([@semcha](https://github.com/semcha))
- [#216](https://github.com/dbt-msft/dbt-sqlserver/pull/216) use new dbt testing framework ([@dataders](https://github.com/dataders) & [@sdebruyn](https://github.com/sdebruyn))

### v1.0.0

Please see [dbt-core v1.0.0 release notes](https://github.com/dbt-labs/dbt-core/releases/tag/v1.0.0) for upstream changes

#### Fixes

- fix index naming when columns contain spaces [#175](https://github.com/dbt-msft/dbt-sqlserver/pull/175)

#### Under the Hood

- re-organize macros to match new structure [#184](https://github.com/dbt-msft/dbt-sqlserver/pull/184)

### v0.21.1

#### features

- Added support for more authentication methods: automatic, environment variables, managed identity. All of them are documented in the readme. [#178](https://github.com/dbt-msft/dbt-sqlserver/pull/178) contributed by [@sdebruyn](https://github.com/sdebruyn)

#### fixes

- fix for [#186](https://github.com/dbt-msft/dbt-sqlserver/issues/186) and [#177](https://github.com/dbt-msft/dbt-sqlserver/issues/177) where new columns weren't being added when snapshotting or incrementing [#188](https://github.com/dbt-msft/dbt-sqlserver/pull/188)

### v0.21.0

Please see [dbt-core v0.21.0 release notes](https://github.com/dbt-labs/dbt-core/releases/tag/v0.21.0) for upstream changes

#### fixes

- in dbt-sqlserver v0.20.0, users couldn't use some out of the box tests, such as accepted_values. users can now also use CTEs in their ~bespoke~ custom data tests
- fixes issue with changing column types in incremental table column type [#152](https://github.com/dbt-msft/dbt-sqlserver/issue/152) [#169](https://github.com/dbt-msft/dbt-sqlserver/pull/169)
- workaround for Azure CLI token expires after one hour. Now we get new tokens for every transaction. [#156](https://github.com/dbt-msft/dbt-sqlserver/issue/156) [#158](https://github.com/dbt-msft/dbt-sqlserver/pull/158)

### v0.20.1

#### fixes:

- workaround for Azure CLI token expires after one hour. Now we get new tokens for every transaction. [#156](https://github.com/dbt-msft/dbt-sqlserver/issue/156) [#158](https://github.com/dbt-msft/dbt-sqlserver/pull/158)

### v0.20.0

#### features:

- dbt-sqlserver will now work with dbt `v0.20.0`. Please see dbt's [upgrading to `v0.20.0` docs](https://docs.getdbt.com/docs/guides/migration-guide/upgrading-to-0-20-0) for more info.
- users can now declare a custom `max_batch_size` in the project configuration to set the batch size used by the seed file loader. [#127](https://github.com/dbt-msft/dbt-sqlserver/issues/127) and [#151](https://github.com/dbt-msft/dbt-sqlserver/pull/151) thanks [@jacobm001](https://github.com/jacobm001)

#### under the hood

- `sqlserver__load_csv_rows` now has a safety provided by `calc_batch_size()` to ensure the insert statements won't exceed SQL Server's 2100 parameter limit. [#127](https://github.com/dbt-msft/dbt-sqlserver/issues/127) and [#151](https://github.com/dbt-msft/dbt-sqlserver/pull/151) thanks [@jacobm001](https://github.com/jacobm001)
- switched to using a `MANIFEST.in` to declare which files should be included
- updated `pyodbc` and `azure-identity` dependencies to their latest versions

### v0.19.2

#### fixes

- fixing and issue with empty seed table that dbt-redshift already addressed with [fishtown-analytics/dbt#2255](https://github.com/fishtown-analytics/dbt/pull/2255) [#147](https://github.com/dbt-msft/dbt-sqlserver/pull/147)
- drop unneeded debugging code that only was run when "Active Directory integrated" was given as the auth method [#149](https://github.com/dbt-msft/dbt-sqlserver/pull/149)
- hotfix for regression introduced by [#126](https://github.com/dbt-msft/dbt-sqlserver/issues/126) that wouldn't surface syntax errors from the SQL engine [#140](https://github.com/dbt-msft/dbt-sqlserver/issues/140) thanks [@jeroen-mostert](https://github.com/jeroen-mostert)!

#### under the hood:

- ensure that macros are not recreated for incremental models [#116](https://github.com/dbt-msft/dbt-sqlserver/issues/116) thanks [@infused-kim](https://github.com/infused-kim)
- authentication now is case-insensitive and accepts both `CLI` and `cli` as options. [#100](https://github.com/dbt-msft/dbt-sqlserver/issues/100) thanks (@JCZuurmond)[https://github.com/JCZuurmond]
- add unit tests for azure-identity related token fetching

### v0.19.1

#### features:

- users can now declare a model's database to be other than the one specified in the profile. This will only work for on-premise SQL Server and Azure SQL Managed Instance. [#126](https://github.com/dbt-msft/dbt-sqlserver/issues/126) thanks [@semcha](https://github.com/semcha)!

#### under the hood

- abandon four-part version names (`v0.19.0.2`) in favor of three-part version names because it isn't [SemVer](https://semver.org/) and it causes problems with the `~=` pip operator used dbt-synapse, a package that depends on dbt-sqlserver
- allow CI to work with the lower-cost serverless Azure SQL [#132](https://github.com/dbt-msft/dbt-sqlserver/pull/132)

### v0.19.0.2

#### fixes

- solved a bug in snapshots introduced in v0.19.0. Fixes: [#108](https://github.com/dbt-msft/dbt-sqlserver/issues/108), [#117](https://github.com/dbt-msft/dbt-sqlserver/issues/117).

### v0.19.0.1

#### fixes

- we now use the correct connection string parameter so MSFT can montior dbt adoption in their telemetry. [#98](https://github.com/dbt-msft/dbt-sqlserver/pull/98)

#### under the hood

- dbt-sqlserver's incremental materialization is now 100% aligneed logically to dbt's global_project behavior! this makes maintaining `dbt-sqlserver` easier by decreasing code footprint. [#102](https://github.com/dbt-msft/dbt-sqlserver/pull/102)
- clean up CI config and corresponding Docker image [#122](https://github.com/dbt-msft/dbt-sqlserver/pull/122)

### v0.19.0

#### New Features:

- dbt-sqlserver's snapshotting now 100% aligneed logically to dbt's snapshotting behavior! Users can now snapshot 'hard-deleted' record as mentioned in the [dbt v0.19.0 release notes](https://github.com/fishtown-analytics/dbt/releases/tag/v0.19.0). An added benefit is that it makes maintaining `dbt-sqlserver` by decreasing code footprint. [#81](https://github.com/dbt-msft/dbt-sqlserver/pull/81) [fishtown-analytics/dbt#3003](https://github.com/fishtown-analytics/dbt/issues/3003)

#### Fixes:

- small snapshot bug addressed via [#81](https://github.com/dbt-msft/dbt-sqlserver/pull/81)
- support for clustered columnstore index creation pre SQL Server 2016. [#88](https://github.com/dbt-msft/dbt-sqlserver/pull/88) thanks [@alangsbo](https://github.com/alangsbo)
- support for scenarios where the target db's collation is different than the server's [#87](https://github.com/dbt-msft/dbt-sqlserver/pull/87) [@alangsbo](https://github.com/alangsbo)

#### Under the hood:

- This adapter has separate CI tests to ensure all the connection methods are working as they should [#75](https://github.com/dbt-msft/dbt-sqlserver/pull/75)
- This adapter has a CI job for running unit tests [#103](https://github.com/dbt-msft/dbt-sqlserver/pull/103)
- Update the tox setup [#105](https://github.com/dbt-msft/dbt-sqlserver/pull/105)

### v0.18.1

#### New Features:

Adds support for:

- SQL Server down to version 2012
- authentication via:
  - Azure CLI (see #71, thanks [@JCZuurmond](https://github.com/JCZuurmond) !), and
  - MSFT ODBC Active Directory options (#53 #55 #58 thanks to [@NandanHegde15](https://github.com/NandanHegde15) and [@alieus](https://github.com/alieus))
- using a named instance (#51 thanks [@alangsbo](https://github.com/alangsbo))
- Adds support down to SQL Server 2012
- The adapter is now automatically tested with Fishtowns official adapter-tests to increase stability when making
  changes and upgrades to the adapter.

#### Fixes:

- Fix for lack of precision in the snapshot check strategy. Previously when executing two check snapshots the same
  second, there was inconsistent data as a result. This was mostly noted when running the automatic adapter tests.
  NOTE: This fix will create a new snapshot version in the target table
  on first run after upgrade.

### v0.18.0.1

#### New Features:

- Adds support for Azure Active Directory as authentication provider

#### Fixes:

- Fix for lack of precision in the snapshot check strategy. (#74 and #56 thanks [@qed](https://github.com/qed)) Previously when executing two check snapshots the same second, there was inconsistent data as a result. This was mostly noted when running the automatic adapter tests.
  NOTE: This fix will create a new snapshot version in the target table
  on first run after upgrade.
- #52 Fix deprecation warning (Thanks [@jnoynaert](https://github.com/jnoynaert))

#### Testing

- The adapter is now automatically tested with Fishtowns official adapter-tests to increase stability when making changes and upgrades to the adapter. (#62 #64 #69 #74)
- We are also now testing specific target configs to make the devs more confident that everything is in working order (#75)

### v0.18.0

#### New Features:

- Adds support for dbt v0.18.0

### v0.15.3.1

#### Fixes:

- Snapshots did not work on dbt v0.15.1 to v0.15.3

### v0.15.3

#### Fixes:

- Fix output of sql in the log files.
- Limited the version of dbt to 0.15, since later versions are unsupported.

### v0.15.2

#### Fixes:

- Fixes an issue with clustered columnstore index not being created.

### v0.15.1

#### New Features:

- Ability to define an index in a poosthook

#### Fixes:

- Previously when a model run was interrupted unfinished models prevented the next run and you had to manually delete them. This is now fixed so that unfinished models will be deleted on next run.

### v0.15.0.1

Fix release for v0.15.0

#### Fixes:

- Setting the port had no effect. Issue #9
- Unable to generate docs. Issue #12

### v0.15.0

Requires dbt v0.15.0 or greater

### pre v0.15.0

Requires dbt v0.14.x
