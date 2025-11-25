# --- utils/schema_manager.py ---

import pyodbc
from utils.common import log_print # Assuming log_print is in common.py
from utils.db_utils import get_table_schema_details, get_sql_type_definition

def _execute_ddl(cursor: pyodbc.Cursor, sql: str, description: str, table_name: str):
    """Helper to execute DDL and log success/failure."""
    try:
        log_print(f"Executing DDL for table '{table_name}': {sql}", level="info")
        cursor.execute(sql)
        # For DDL that doesn't return rows, commit is usually handled by the connection's autocommit setting
        # or explicitly after a set of DDL operations.
        # If connection is not autocommit, ensure commit is called at the right place.
        log_print(f"Successfully executed DDL: {description} for table '{table_name}'.", level="success")
        return True
    except pyodbc.Error as e:
        log_print(f"Failed to execute DDL: {description} for table '{table_name}'. SQL: {sql}. Error: {e}", level="error")
        return False

def _build_create_table_sql(table_name: str, schema_name: str, source_schema_details: dict) -> str | None:
    """
    Builds the CREATE TABLE SQL statement based on source schema details.
    """
    if not source_schema_details or not source_schema_details['columns']:
        log_print(f"Cannot build CREATE TABLE SQL for '{table_name}': Source schema details are missing or empty.", level="error")
        return None

    column_definitions = []
    for col_name, col_details in sorted(source_schema_details['columns'].items(), key=lambda item: item[1]['ordinal_position']):
        col_def_parts = [f"[{col_name}]"]
        col_def_parts.append(get_sql_type_definition(col_details))
        
        # Nullability
        col_def_parts.append("NOT NULL" if not col_details['is_nullable'] else "NULL")
        
        # Default constraint (basic handling, might need more complex parsing for some defaults)
        # if col_details['column_default'] is not None:
        #     # Formatting default values can be tricky, e.g., strings need quotes, GETDATE() is a function
        #     # This is a simplified version. For robust default handling, more logic is needed.
        #     default_val = col_details['column_default']
        #     # Example: (getdate()) or (('some string')) or ((0))
        #     # Removing outer parentheses if they exist from INFORMATION_SCHEMA
        #     if default_val.startswith('(') and default_val.endswith(')'):
        #         default_val = default_val[1:-1]
        #     col_def_parts.append(f"DEFAULT {default_val}")

        column_definitions.append(" ".join(col_def_parts))

    create_table_sql = f"CREATE TABLE [{schema_name}].[{table_name}] (\n    "
    create_table_sql += ",\n    ".join(column_definitions)
    
    # Add Primary Key constraint
    if source_schema_details['primary_key_columns']:
        pk_cols_str = ", ".join([f"[{col}]" for col in source_schema_details['primary_key_columns']])
        constraint_name = source_schema_details['primary_key_constraint_name']
        if not constraint_name: # Generate a default PK name if source doesn't have one (should be rare)
            constraint_name = f"PK_{table_name}"
        create_table_sql += f",\n    CONSTRAINT [{constraint_name}] PRIMARY KEY ({pk_cols_str})"
    
    create_table_sql += "\n);"
    return create_table_sql

def align_target_schema_to_source(
    source_cursor: pyodbc.Cursor,
    target_cursor: pyodbc.Cursor,
    table_name: str,
    target_db_name: str, # Used for logging, actual operations use target_cursor which is connected to target_db
    source_schema_name: str = 'dbo', # Assuming 'dbo' for source
    target_schema_name: str = 'dbo'  # Assuming 'dbo' for target
) -> bool:
    """
    Aligns the schema of a target table to match a source table according to the agreed strategy.
    Returns True if schema is aligned and sync can proceed, False otherwise.
    """
    log_print(f"Starting schema alignment for table: {source_schema_name}.{table_name} -> {target_schema_name}.{table_name} in target database.", level="info")

    source_schema = get_table_schema_details(source_cursor, table_name, source_schema_name)
    if not source_schema or not source_schema['columns']:
        log_print(f"Could not retrieve schema for source table {source_schema_name}.{table_name}. Halting for this table.", level="error")
        return False

    target_schema = get_table_schema_details(target_cursor, table_name, target_schema_name)

    # --- A. Initial Setup & Table Creation ---
    if target_schema is None:
        log_print(f"Target table {target_schema_name}.{table_name} does not exist. Attempting to create.", level="info")
        create_sql = _build_create_table_sql(table_name, target_schema_name, source_schema)
        if not create_sql:
            return False # Error logged in helper
        
        if _execute_ddl(target_cursor, create_sql, f"Create table {target_schema_name}.{table_name}", table_name):
            target_cursor.connection.commit() # Commit after successful DDL
            log_print(f"Successfully created target table {target_schema_name}.{table_name}.", level="success")
            return True
        else:
            target_cursor.connection.rollback() # Rollback on DDL failure
            return False

    # --- B. Ongoing Schema Reconciliation (Target Table Exists) ---
    log_print(f"Target table {target_schema_name}.{table_name} exists. Comparing schemas.", level="info")
    schema_changed = False # Flag to track if any DDL was successfully executed

    # 1. Primary Key Reconciliation
    source_pk_cols = sorted(source_schema['primary_key_columns'])
    target_pk_cols = sorted(target_schema['primary_key_columns'])
    source_pk_name = source_schema['primary_key_constraint_name']
    target_pk_name = target_schema['primary_key_constraint_name']

    if source_pk_cols and not target_pk_cols:
        log_print(f"Source table {table_name} has PK {source_pk_cols} but target is missing PK. Attempting to add.", level="warning")
        pk_cols_str = ", ".join([f"[{col}]" for col in source_pk_cols])
        constraint_name = source_pk_name or f"PK_{table_name}" # Use source name or generate
        add_pk_sql = f"ALTER TABLE [{target_schema_name}].[{table_name}] ADD CONSTRAINT [{constraint_name}] PRIMARY KEY ({pk_cols_str})"
        
        if not _execute_ddl(target_cursor, add_pk_sql, f"Add PK {constraint_name}", table_name):
            log_print(f"Failed to add PK to target table {table_name}. Attempting TRUNCATE and re-add PK.", level="error")
            try:
                target_cursor.execute(f"TRUNCATE TABLE [{target_schema_name}].[{table_name}]")
                log_print(f"Successfully TRUNCATED target table {table_name}.", level="info")
                if not _execute_ddl(target_cursor, add_pk_sql, f"Re-attempt Add PK {constraint_name} after truncate", table_name):
                    log_print(f"CRITICAL: Failed to add PK even after truncate for table {table_name}. Manual intervention required.", level="critical")
                    target_cursor.connection.rollback()
                    return False # Halt for this table
                schema_changed = True
                # Data will be fully re-synced for this table
            except pyodbc.Error as trunc_err:
                log_print(f"CRITICAL: Failed to TRUNCATE table {table_name} during PK recreation: {trunc_err}. Manual intervention required.", level="critical")
                target_cursor.connection.rollback()
                return False # Halt for this table
        else:
            schema_changed = True

    elif source_pk_cols != target_pk_cols:
        # This includes cases where source has PK and target has different PK, or source has no PK but target does.
        log_print(f"CRITICAL: Primary Key mismatch for table {table_name}. Source PK: {source_pk_cols}, Target PK: {target_pk_cols}. Manual intervention required.", level="critical")
        return False # Halt for this table

    # 2. Column-by-Column Reconciliation
    source_cols = source_schema['columns']
    target_cols = target_schema['columns']

    # Check for columns to add or alter
    for col_name, src_col_details in source_cols.items():
        src_col_type_def = get_sql_type_definition(src_col_details)
        src_col_nullability = "NOT NULL" if not src_col_details['is_nullable'] else "NULL"

        if col_name not in target_cols:
            log_print(f"Column [{col_name}] missing in target table {table_name}. Attempting to add.", level="info")
            add_col_sql = f"ALTER TABLE [{target_schema_name}].[{table_name}] ADD [{col_name}] {src_col_type_def} {src_col_nullability}"
            # Handling default values for new columns can be complex, especially if they are functions like GETDATE()
            # or require specific quoting. For now, adding without default, or simple default.
            # if src_col_details['column_default'] is not None:
            #     add_col_sql += f" DEFAULT {src_col_details['column_default']}" # Needs careful formatting
            
            if not _execute_ddl(target_cursor, add_col_sql, f"Add column {col_name}", table_name):
                target_cursor.connection.rollback()
                return False # Halt if adding a column fails
            schema_changed = True
        else:
            # Column exists, check for differences (type, length, nullability)
            tgt_col_details = target_cols[col_name]
            tgt_col_type_def = get_sql_type_definition(tgt_col_details)
            tgt_col_nullability = "NOT NULL" if not tgt_col_details['is_nullable'] else "NULL"

            # Normalize for comparison (e.g., VARCHAR(MAX) vs VARCHAR(-1))
                            
            if src_col_type_def != tgt_col_type_def or src_col_nullability != tgt_col_nullability:
                log_print(f"Schema difference for column [{col_name}] in table {table_name}: "
                          f"Source='{src_col_type_def} {src_col_nullability}', Target='{tgt_col_type_def} {tgt_col_nullability}'.", level="info")

                # Determine if alteration is "safe"
                is_safe_alteration = False
                # Example "safe" alterations (this logic needs to be robust):
                # 1. Changing NULL to NOT NULL is only safe if no NULLs exist or a default is provided.
                #    For now, we consider changing NULL to NOT NULL as unsafe to automate without default.
                # 2. Changing NOT NULL to NULL is generally safe.
                if src_col_details['is_nullable'] and not tgt_col_details['is_nullable']: # Target is NOT NULL, Source is NULL
                    is_safe_alteration = True 
                # 3. Increasing length of nvarchar/varchar
                elif src_col_details['data_type'] in ['nvarchar', 'varchar'] and \
                     tgt_col_details['data_type'] == src_col_details['data_type'] and \
                     (src_col_details['max_length'] == -1 or \
                      (src_col_details['max_length'] or 0) > (tgt_col_details['max_length'] or 0)):
                    is_safe_alteration = True
                # 4. INT to BIGINT
                elif src_col_details['data_type'] == 'bigint' and tgt_col_details['data_type'] == 'int':
                    is_safe_alteration = True
                # 5. DECIMAL precision/scale increase (same scale, increased precision; or increased scale & precision)
                elif src_col_details['data_type'] in ['decimal', 'numeric'] and \
                     tgt_col_details['data_type'] == src_col_details['data_type'] and \
                     (src_col_details['numeric_precision'] or 0) >= (tgt_col_details['numeric_precision'] or 0) and \
                     (src_col_details['numeric_scale'] or 0) >= (tgt_col_details['numeric_scale'] or 0):
                    # This needs to be more precise: increasing scale is only safe if precision also increases enough.
                    # A simpler safe rule: P' >= P and S' = S. Or P' >= P and S' >= S
                    if (src_col_details['numeric_precision'] or 0) >= (tgt_col_details['numeric_precision'] or 0) and \
                       (src_col_details['numeric_scale'] == tgt_col_details['numeric_scale']):
                        is_safe_alteration = True

                if is_safe_alteration:
                    log_print(f"Attempting SAFE alteration for column [{col_name}] in {table_name}.", level="info")
                    alter_col_sql = f"ALTER TABLE [{target_schema_name}].[{table_name}] ALTER COLUMN [{col_name}] {src_col_type_def} {src_col_nullability}"
                    if not _execute_ddl(target_cursor, alter_col_sql, f"Safe alter column {col_name}", table_name):
                        target_cursor.connection.rollback()
                        return False # Halt if even a safe alter fails
                    schema_changed = True
                else:
                    log_print(f"CRITICAL: Unsafe or complex schema alteration required for column [{col_name}] in table {table_name}. "
                              f"Source='{src_col_type_def} {src_col_nullability}', Target='{tgt_col_type_def} {tgt_col_nullability}'. "
                              "Manual intervention required.", level="critical")
                    return False # Halt for this table

    # Check for extraneous columns in target
    for col_name in target_cols:
        if col_name not in source_cols:
            log_print(f"Warning: Column [{col_name}] exists in target table {target_schema_name}.{table_name} but not in source. This column was not dropped.", level="warning")

    if schema_changed:
        log_print(f"Schema for table {table_name} was modified. Committing changes.", level="info")
        target_cursor.connection.commit()
    else:
        log_print(f"Schema for table {table_name} is already aligned or only had extraneous columns (not dropped).", level="info")
        # No DDL changes to commit, but if prior DDL (like PK creation) happened and wasn't committed, it should be.
        # The commit is now after each successful DDL or group.

    return True # Schema is considered aligned for sync to proceed
