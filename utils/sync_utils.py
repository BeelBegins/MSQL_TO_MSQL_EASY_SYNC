# --- utils/sync_utils.py ---

import pyodbc
import threading
import logging # Ensure logging is configured in main.py
from datetime import datetime, timedelta
import traceback # For detailed error remarks
from concurrent.futures import ThreadPoolExecutor, as_completed # For concurrent table sync

# Assuming utils is a package or paths are set up for these imports
from utils.db_utils import (
    connect_to_db,
    ensure_database_exists, 
    ensure_sync_schema_and_meta, 
    get_sync_meta_entry,
    update_last_synced_value,
    update_sync_meta_status,
    get_table_schema_details 
)
from utils.common import (
    log_print,
    TABLES_TO_SYNC, 
    SYNC_METHODS,   
    BATCH_SIZE_MAP,
    DEFAULT_BATCH_SIZE, 
    SYNC_LOOKBACK_DAYS,
    MAX_CONCURRENT_TABLES_PER_BRANCH # New configuration import
)
from utils.schema_manager import align_target_schema_to_source
from utils.common import build_query as common_build_query


def load_connections(file_path="connection_strings.txt"):
    """Loads source and target connection configurations from a file."""
    conns = []
    try:
        with open(file_path, 'r') as f:
            lines = [line.strip() for line in f if line.strip() and not line.startswith('#')]
        for line_num, line in enumerate(lines, 1):
            parts = line.split(',')
            if len(parts) == 5: 
                server, db, user, pwd, tgt_flag = parts
                port = '1433' 
            elif len(parts) == 6: 
                server, port, db, user, pwd, tgt_flag = parts
            else:
                log_print(f"Skipping malformed line {line_num} in {file_path}: {line}", level="warning")
                continue
            
            conns.append({
                'server': server.strip(),
                'port': port.strip(),
                'database': db.strip(),
                'username': user.strip(),
                'password': pwd, 
                'target_flag': tgt_flag.strip().lower()
            })
        log_print(f"Loaded {len(conns)} connection configurations from {file_path}", level="info")
    except FileNotFoundError:
        log_print(f"Connection file '{file_path}' not found.", level="critical")
        raise
    except Exception as e:
        log_print(f"Error loading connection strings from {file_path}: {e}", level="critical")
        raise
    return conns

def db_config(cfg: dict) -> dict:
    """Extracts database connection parameters from a config dictionary."""
    return {k: v for k, v in cfg.items() if k in ('server', 'port', 'database', 'username', 'password')}

def _get_branch_name(source_db_cursor: pyodbc.Cursor, server_name_for_fallback: str) -> str:
    """
    Determines the branch name, typically from a 'Logo' table or falls back to server name.
    """
    try:
        source_db_cursor.execute("SELECT TOP 1 BOTMESS1 FROM Logo WITH (NOLOCK)")
        row = source_db_cursor.fetchone()
        if row and row[0] and str(row[0]).strip():
            branch = str(row[0]).strip().lower()
            log_print(f"Determined branch name from Logo table: {branch}", level="info")
            return branch
        else:
            log_print("BOTMESS1 from Logo table is NULL or empty. Using server name fallback.", level="warning")
    except pyodbc.Error as e:
        log_print(f"Could not fetch branch name from Logo table (Error: {e}). Using server name as fallback.", level="warning")
    
    fallback_branch_name = server_name_for_fallback.split('.')[0].split('\\')[0].lower()
    log_print(f"Using server name as fallback branch name: {fallback_branch_name}", level="info")
    return fallback_branch_name


def _determine_watermark_and_pk_columns(table_name: str, source_schema_details: dict) -> tuple[str | None, str | None]:
    """
    Determines the watermark column for querying and the primary key column for MERGE.
    Returns (watermark_col_for_query, pk_col_for_merge)
    """
    if not source_schema_details or not source_schema_details['primary_key_columns']:
        log_print(f"Cannot determine PK for table {table_name} as source schema or PK info is missing.", level="error")
        return None, None
    
    pk_col_for_merge = source_schema_details['primary_key_columns'][0] 

    sync_method_config = SYNC_METHODS.get(table_name.lower(), 'autono')
    watermark_col_for_query = pk_col_for_merge 

    if sync_method_config not in ['autono', 'timestamp', 'hybrid', 'full']:
        watermark_col_for_query = sync_method_config
    elif sync_method_config == 'timestamp':
        if table_name.lower() in ('saledetail', 'saleheader'):
             watermark_col_for_query = 'TrnDate'
        elif table_name.lower() == 'debitheader':
             watermark_col_for_query = 'VoucherDate'
    
    log_print(f"Table {table_name}: Watermark/Query Column: {watermark_col_for_query}, Merge PK: {pk_col_for_merge}", level="debug")
    return watermark_col_for_query, pk_col_for_merge


def _upsert_batch_atomic(
    target_cursor: pyodbc.Cursor, 
    table_name: str,
    columns_in_batch: list[str],
    batch_rows: list[pyodbc.Row],
    pk_col_for_merge: str, 
    branch_name_for_meta: str,
    watermark_col_for_meta_update: str,
    current_batch_last_val_for_meta: str
):
    """
    Upserts a batch of data and updates the SyncMeta.LastValue within the same transaction.
    The calling function (sync_table) is responsible for commit/rollback of the overall transaction.
    """
    if not batch_rows:
        return

    placeholders = ','.join('?' for _ in columns_in_batch)
    col_list_sql = ','.join(f"[{c}]" for c in columns_in_batch)
    
    if pk_col_for_merge not in columns_in_batch:
        log_print(f"CRITICAL: PK column '{pk_col_for_merge}' for MERGE not found in fetched columns: {columns_in_batch}. Halting for {table_name}.", level="critical")
        raise ValueError(f"PK column '{pk_col_for_merge}' for MERGE not in fetched columns for {table_name}.")

    set_clause_parts = [f"target.[{c}] = source.[{c}]" for c in columns_in_batch if c.lower() != pk_col_for_merge.lower()]
    set_clause = ', '.join(set_clause_parts) if set_clause_parts else f"target.[{pk_col_for_merge}] = source.[{pk_col_for_merge}]"

    chunk_size = max(1, 2000 // len(columns_in_batch)) if columns_in_batch else 1 

    target_cursor.fast_executemany = True

    for i in range(0, len(batch_rows), chunk_size):
        current_chunk = batch_rows[i:i + chunk_size]
        values_clause_for_chunk = ', '.join([f"({placeholders})" for _ in current_chunk])
        
        merge_sql = f"""
        MERGE INTO [{table_name}] AS target
        USING (VALUES {values_clause_for_chunk}) AS source ({col_list_sql})
        ON target.[{pk_col_for_merge}] = source.[{pk_col_for_merge}] 
        WHEN MATCHED THEN UPDATE SET {set_clause}
        WHEN NOT MATCHED BY TARGET THEN INSERT ({col_list_sql}) VALUES ({', '.join(f'source.[{c}]' for c in columns_in_batch)});
        """
        params_for_chunk = [val for row_tuple in current_chunk for val in row_tuple]
        
        try:
            target_cursor.execute(merge_sql, params_for_chunk)
        except pyodbc.IntegrityError as ie:
            log_print(f"IntegrityError during MERGE on {table_name} (chunk {i // chunk_size + 1}). Error: {ie}. This batch will be rolled back.", level="warning")
            raise 
    
    update_last_synced_value(target_cursor, branch_name_for_meta, table_name, current_batch_last_val_for_meta)


def sync_table(table_to_sync: str, source_branch_config: dict, target_server_config: dict, branch_identifier: str, running_state: dict):
    thread_name = threading.current_thread().name # For more specific logging
    log_print(f"[{thread_name}] Starting sync for table: {table_to_sync}, branch: {branch_identifier}", level="info")


    safe_branch_identifier = branch_identifier.replace('-', '_').replace(' ', '_')
    target_db_name = f"db_{safe_branch_identifier}"

    src_conn = None
    tgt_conn = None
    current_run_batches_processed = 0 

    try:
        if not running_state['is_running']: 
            log_print(f"[{thread_name}] Shutdown initiated before starting sync for {table_to_sync}, branch {branch_identifier}.", level="info")
            return 

        ensure_database_exists(master_conn_details=db_config(target_server_config), db_name=target_db_name)

        src_conn_params = db_config(source_branch_config)
        src_conn = connect_to_db(**src_conn_params)
        
        tgt_conn_details = {**db_config(target_server_config), 'database': target_db_name, 'autocommit': False}
        tgt_conn = connect_to_db(**tgt_conn_details)

        ensure_sync_schema_and_meta(tgt_conn) 

        schema_aligned = False
        source_schema_details = None
        
        with tgt_conn.cursor() as t_meta_cursor:
            get_sync_meta_entry(t_meta_cursor, branch_identifier, table_to_sync, create_if_not_exists=True)
            update_sync_meta_status(t_meta_cursor, branch_identifier, table_to_sync, 'InProgress', f'[{thread_name}] Starting sync cycle.')
            tgt_conn.commit()

        if not running_state['is_running']: return

        try:
            with src_conn.cursor() as s_cursor, tgt_conn.cursor() as t_align_cursor:
                schema_aligned = align_target_schema_to_source(
                    s_cursor, t_align_cursor, table_to_sync, target_db_name,
                    source_schema_name='dbo', target_schema_name='dbo'
                )
        except Exception as schema_exc:
            log_print(f"[{thread_name}] CRITICAL: Exception during schema alignment for {table_to_sync}, branch {branch_identifier}. Error: {schema_exc}", level="critical")
            with tgt_conn.cursor() as t_err_cursor:
                update_sync_meta_status(t_err_cursor, branch_identifier, table_to_sync, 'SchemaError', f"[{thread_name}] Alignment failed: {str(schema_exc)[:1000]}")
                tgt_conn.commit()
            return 

        if not schema_aligned:
            log_print(f"[{thread_name}] Skipping data sync for table {table_to_sync}, branch {branch_identifier} due to schema alignment issues.", level="warning")
            return

        if not running_state['is_running']: return

        with src_conn.cursor() as s_cursor: 
            source_schema_details = get_table_schema_details(s_cursor, table_to_sync, 'dbo')
        
        if not source_schema_details or not source_schema_details['columns']:
            log_print(f"[{thread_name}] Could not retrieve schema for source table {table_to_sync} after alignment. Skipping data sync.", level="error")
            with tgt_conn.cursor() as t_err_cursor:
                update_sync_meta_status(t_err_cursor, branch_identifier, table_to_sync, 'Failed', f'[{thread_name}] Could not get source schema.')
                tgt_conn.commit()
            return
        
        ordered_source_cols_tuples = sorted(source_schema_details['columns'].items(), key=lambda item: item[1]['ordinal_position'])
        select_cols_for_query = [col_name for col_name, _ in ordered_source_cols_tuples]
        
        if not select_cols_for_query:
            log_print(f"[{thread_name}] No columns found to select for table {table_to_sync}. Skipping data sync.", level="error")
            # ... (similar status update and commit as above)
            return

        watermark_col, pk_col_for_merge = _determine_watermark_and_pk_columns(table_to_sync, source_schema_details)
        if not watermark_col or not pk_col_for_merge:
            log_print(f"[{thread_name}] Could not determine watermark or PK column for {table_to_sync}. Skipping data sync.", level="error")
            # ... (similar status update and commit as above)
            return

        current_meta_entry = None
        with tgt_conn.cursor() as t_meta_cursor:
            current_meta_entry = get_sync_meta_entry(t_meta_cursor, branch_identifier, table_to_sync, create_if_not_exists=False)
        
        if not current_meta_entry: 
            log_print(f"[{thread_name}] CRITICAL: SyncMeta entry disappeared for {branch_identifier}:{table_to_sync}. Halting.", level="critical")
            return
            
        current_last_synced_val = current_meta_entry['LastValue']
        total_rows_synced_for_table_this_run = 0
        sync_method_for_table = SYNC_METHODS.get(table_to_sync.lower(), 'autono')
        query_last_val = '0' if sync_method_for_table == 'full' else current_last_synced_val
        
        if sync_method_for_table == 'full':
             log_print(f"[{thread_name}] Performing full sync for {table_to_sync}, branch {branch_identifier}.", level="info")
             with tgt_conn.cursor() as t_meta_cursor:
                update_sync_meta_status(t_meta_cursor, branch_identifier, table_to_sync, 'InProgress', f'[{thread_name}] Starting full sync data load.')
                tgt_conn.commit()

        if not running_state['is_running']: return

        data_sync_loop_error = None
        try: 
            with tgt_conn.cursor() as t_data_cursor: 
                while True:
                    if not running_state['is_running']: 
                        log_print(f"[{thread_name}] Shutdown signaled during data sync for {table_to_sync}. Halting batch processing.", "warning")
                        data_sync_loop_error = InterruptedError("Shutdown signaled")
                        break

                    query = common_build_query(
                        table_name=table_to_sync, select_columns=select_cols_for_query,
                        watermark_column=watermark_col, last_synced_value=query_last_val,
                        sync_method=sync_method_for_table
                    )
                    log_print(f"[{thread_name}] Executing query for {table_to_sync} batch {current_run_batches_processed + 1}: {query}", level="debug")
                    
                    rows = []
                    actual_cols_from_query = []
                    with src_conn.cursor() as src_data_cursor:
                        src_data_cursor.execute(query)
                        rows = src_data_cursor.fetchall()
                        if rows: 
                            actual_cols_from_query = [col_desc[0] for col_desc in src_data_cursor.description]

                    if not rows:
                        log_print(f"[{thread_name}] No more rows for {table_to_sync}, watermark: {watermark_col} > '{query_last_val}'.", level="info")
                        break 
                    
                    current_run_batches_processed += 1
                    log_print(f"[{thread_name}] Fetched {len(rows)} rows for {table_to_sync} batch {current_run_batches_processed}.", level="debug")
                    
                    if watermark_col not in actual_cols_from_query:
                        msg = f"Watermark column '{watermark_col}' not in fetched columns: {actual_cols_from_query} for {table_to_sync}."
                        log_print(f"[{thread_name}] CRITICAL: {msg}", level="critical")
                        raise ValueError(msg)

                    next_last_val_for_meta = str(max(row[actual_cols_from_query.index(watermark_col)] for row in rows))

                    _upsert_batch_atomic( 
                        t_data_cursor, table_to_sync, actual_cols_from_query, rows,
                        pk_col_for_merge, branch_identifier, watermark_col, 
                        next_last_val_for_meta
                    )
                    
                    total_rows_synced_for_table_this_run += len(rows)
                    log_print(f"[{thread_name}] Processed batch {current_run_batches_processed} ({len(rows)} rows) for {branch_identifier}:{table_to_sync}. "
                              f"New watermark ({watermark_col}): {next_last_val_for_meta}", level="success")
                    
                    if sync_method_for_table == 'full':
                        log_print(f"[{thread_name}] Full sync for {table_to_sync} processed one batch of {len(rows)} rows.", level="info")
                        break 
                    
                    query_last_val = next_last_val_for_meta
            
            if not data_sync_loop_error: 
                with tgt_conn.cursor() as t_final_status_cursor:
                    update_sync_meta_status(t_final_status_cursor, branch_identifier, table_to_sync, 'Complete', 
                                            f'[{thread_name}] Sync cycle completed. {total_rows_synced_for_table_this_run} rows processed.')
                tgt_conn.commit() 
                log_print(f"[{thread_name}] Table {table_to_sync}, branch {branch_identifier} marked as 'Complete'.", level="success")

        except pyodbc.Error as data_sync_err: 
            data_sync_loop_error = data_sync_err
            log_print(f"[{thread_name}] Error during data sync for {branch_identifier}:{table_to_sync}. Error: {data_sync_err}", level="error")
            try: tgt_conn.rollback() 
            except pyodbc.Error as rb_err: log_print(f"Rollback failed: {rb_err}", level="error")
        except Exception as general_err:
            data_sync_loop_error = general_err
            log_print(f"[{thread_name}] General error during data sync for {branch_identifier}:{table_to_sync}. Error: {general_err}", level="critical")
            try: tgt_conn.rollback()
            except pyodbc.Error as rb_err: log_print(f"Rollback failed: {rb_err}", level="error")

        if data_sync_loop_error:
            error_message = f"[{thread_name}] Sync interrupted: {str(data_sync_loop_error)[:1000]}"
            final_status = 'Pending' if current_run_batches_processed > 0 else 'Failed'
            log_print(f"[{thread_name}] Data sync for {table_to_sync} ended with error. Status: '{final_status}'. Remarks: {error_message}", level="warning")
            try:
                with tgt_conn.cursor() as t_err_status_cursor:
                    update_sync_meta_status(t_err_status_cursor, branch_identifier, table_to_sync, final_status, error_message)
                tgt_conn.commit() 
            except Exception as status_update_err:
                log_print(f"[{thread_name}] CRITICAL: Failed to update error status for {table_to_sync}. Error: {status_update_err}", level="critical")
                try: tgt_conn.rollback() 
                except pyodbc.Error as rb_err: log_print(f"Rollback failed: {rb_err}", level="error")

        log_print(f"[{thread_name}] Data sync process finished for {table_to_sync}, branch {branch_identifier}. Total rows this run: {total_rows_synced_for_table_this_run}.", level="info")

    except pyodbc.Error as db_conn_err:
        log_print(f"[{thread_name}] DB conn/setup error for {table_to_sync}, branch {branch_identifier}: {db_conn_err}", level="critical")
        if tgt_conn:
            try:
                with tgt_conn.cursor() as t_crit_cursor:
                    update_sync_meta_status(t_crit_cursor, branch_identifier, table_to_sync, 'Failed', f"[{thread_name}] Connection/setup error: {str(db_conn_err)[:1000]}")
                tgt_conn.commit()
            except: pass 
    except Exception as e:
        log_print(f"[{thread_name}] General failure in sync_table for {table_to_sync}, branch {branch_identifier}: {e}", level="critical")
        log_print(traceback.format_exc(), level="debug") 
        if tgt_conn:
            try:
                with tgt_conn.cursor() as t_crit_cursor:
                    update_sync_meta_status(t_crit_cursor, branch_identifier, table_to_sync, 'Failed', f"[{thread_name}] Unexpected error: {str(e)[:1000]}")
                tgt_conn.commit()
            except: pass
    finally:
        if src_conn:
            try: src_conn.close()
            except pyodbc.Error: pass 
            log_print(f"[{thread_name}] Source connection closed for {table_to_sync}, branch {branch_identifier}.", level="debug")
        if tgt_conn:
            try: tgt_conn.close()
            except pyodbc.Error: pass
            log_print(f"[{thread_name}] Target connection closed for {table_to_sync}, branch {branch_identifier}.", level="debug")


def sync_branch(source_branch_config: dict, target_server_config: dict, running_state: dict):
    # This function will now use a ThreadPoolExecutor to sync tables concurrently for this branch
    
    source_conn_params = db_config(source_branch_config)
    branch_identifier = None
    temp_src_conn_for_branch_name = None

    try:
        if not running_state['is_running']: return

        temp_src_conn_for_branch_name = connect_to_db(**source_conn_params)
        with temp_src_conn_for_branch_name.cursor() as cur:
            branch_identifier = _get_branch_name(cur, source_conn_params['server'])
    except Exception as e:
        log_print(f"Could not connect to source {source_conn_params.get('server','<unknown>')}/{source_conn_params.get('database','<unknown>')} to determine branch name: {e}. Skipping this branch.", level="error")
        return
    finally:
        if temp_src_conn_for_branch_name:
            try: temp_src_conn_for_branch_name.close()
            except pyodbc.Error: pass

    if not branch_identifier:
        log_print(f"Branch identifier could not be determined for source {source_conn_params.get('server','<unknown>')}. Skipping.", level="error")
        return

    branch_log_prefix = f"Branch '{branch_identifier}' (Source: {source_conn_params.get('server','<unknown>')}/{source_conn_params.get('database','<unknown>')})"
    log_print(f"{branch_log_prefix} - Starting sync process.", level="info")

    # Use a ThreadPoolExecutor for syncing tables of this branch concurrently
    # MAX_CONCURRENT_TABLES_PER_BRANCH should be defined in common.py or sync_config.py
    # Default to 3 if not found, for safety.
    num_table_workers = getattr(logging, 'MAX_CONCURRENT_TABLES_PER_BRANCH', MAX_CONCURRENT_TABLES_PER_BRANCH) if 'MAX_CONCURRENT_TABLES_PER_BRANCH' in globals() else 3


    with ThreadPoolExecutor(max_workers=num_table_workers, thread_name_prefix=f"{branch_identifier}_table_sync") as executor:
        futures_tables = {}
        for table_name in TABLES_TO_SYNC:
            if not running_state['is_running']:
                log_print(f"{branch_log_prefix} - Shutdown signaled. Halting submission of further table sync tasks.", level="warning")
                # Cancel already submitted futures that haven't started
                for f in futures_tables.values():
                    if not f.done(): f.cancel()
                break
            
            log_print(f"{branch_log_prefix} - Submitting sync task for table: {table_name}", level="info")
            future = executor.submit(sync_table, table_name, source_branch_config, target_server_config, branch_identifier, running_state)
            futures_tables[future] = table_name
        
        log_print(f"{branch_log_prefix} - All table sync tasks submitted. Waiting for completion...", level="info")
        for future in as_completed(futures_tables):
            table_name = futures_tables[future]
            try:
                future.result() # Wait for completion and retrieve result (or raise exception)
                log_print(f"{branch_log_prefix} - Successfully completed sync for table: {table_name}", level="info")
            except Exception as exc:
                log_print(f"{branch_log_prefix} - Sync for table {table_name} generated an exception: {exc}", level="error")
                # Optionally, log the full traceback for the exception from the thread
                # logging.exception(f"Traceback for {branch_log_prefix} table {table_name} exception:")


    log_print(f"{branch_log_prefix} - Completed all table sync operations for this branch.", level="success")

