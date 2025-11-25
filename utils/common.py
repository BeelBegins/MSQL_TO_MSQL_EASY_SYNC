import logging
from datetime import datetime, timedelta

# --- Configuration Constants ---
SYNC_LOOKBACK_DAYS = 0
DEFAULT_BATCH_SIZE = 10000
MAX_CONCURRENT_TABLES_PER_BRANCH = 10 # Or your desired number

BATCH_SIZE_MAP = {
    'saledetail': 10000,
    'debitdetail': 5000,
    'saleheader': 5000,
    'Item': 5000,
    'Supplier': 5000,
    'logo': 200,  # Note: 'logo' might be small, but if large, 'full' sync with SELECT * can be heavy
    'tbl_ChartofAccount': 110
}

# Sync strategies define how to control batch filtering and watermarking per table.
SYNC_METHODS = {
    'saledetail': 'autono',
    'saleheader': 'Autono',  # This implies 'billno' is the watermark column for querying
    'supplier': 'full',
    'debitdetail': 'autono',
    'debitheader': 'VoucherNo', # This implies 'Voucherno' is the watermark column for querying
    'logo': 'full',
    'tbl_chartofaccount': 'full',
    'BallotingSys': 'CouponNo',
    'Item':'timestamp',
    'Brand':'timestamp',
    'ITEMOTHERS':'timestamp',
    'Category':'timestamp',
    'SubCategory':'timestamp'
    
}

# MASTER LIST: Define which tables are *currently active* for sync and schema management
# This list should be the single source of truth for tables to be processed.
# Example: TABLES_TO_SYNC = list(SYNC_METHODS.keys()) # To sync all defined tables
TABLES_TO_SYNC = [
    'SALEDETAIL',
    'SALEHEADER',
    #'SALEHEADERCUSTOMER',
    'Item',
    # 'SALERDETAIL',
    # 'SALEMOP',
    # 'SALERESTAURANT'
    'debitdetail',
    'debitheader',
    'whdebitdetail',
    'whdebitheader',
    'BallotingSys',
    #'tbl_ChartofAccount',
    'logo',
    'Supplier',
    #'Brand',
    'ITEMOTHERS',
    #'Category',
    #'SubCategory'
    'Tbl_V_C',
    'Tbl_V_P'
]
    
# OVERRIDE_PK_COL is not actively used by the new schema management for PK detection from source,
# but might be useful if a specific watermark column different from the actual PK is needed
# for SYNC_METHODS like 'autono' where the PK isn't suitable for incremental logic.
# For now, we assume the 'pk_col' passed to build_query is the correct watermark.
OVERRIDE_PK_COL = {}

DIAGNOSTIC_SUPPORT_ENABLED = True  # Toggle for diagnostics

# --- Logging Function ---
def log_print(msg, level="info"):
    """
    Prints a message to console and logs it to configured loggers.
    Levels: "info", "error", "warning", "debug", "success", "critical"
    """
    print(msg, flush=True) # Print to console immediately

    # Basic logging to a general log file (configured in main.py)
    if level == "error":
        logging.error(msg)
    elif level == "warning":
        logging.warning(msg)
    elif level == "debug":
        logging.debug(msg)
    elif level == "critical":
        logging.critical(msg)
    else: # "info", "success", or any other
        logging.info(msg)

    # Log to specific "success" or "errors" logger if they are configured
    # These are typically configured with different file handlers in main.py
    if level == "success":
        success_logger = logging.getLogger("success") # Get an already configured logger
        success_logger.info(msg)
    elif level == "error" or level == "critical": # Also log critical errors to the errors file
        error_logger = logging.getLogger("errors") # Get an already configured logger
        error_logger.error(msg)


# --- Query Building Function ---
def build_query(
    table_name: str,
    select_columns: list[str], # New parameter: list of column names to select
    watermark_column: str,     # The column used for incremental logic (WHERE clause) and ORDER BY
    last_synced_value: str,
    sync_method: str | None = None # Optional: pass sync_method if not derivable from table_name
    ) -> str:
    """
    Builds the SQL query for fetching a batch of data from the source table.
    Uses explicit column selection.

    Args:
        table_name: Name of the table.
        select_columns: List of column names to include in the SELECT statement.
        watermark_column: The column used for the incremental WHERE condition and ORDER BY.
                          For 'full' sync, this is used for ORDER BY.
        last_synced_value: The last synced value of the watermark_column.
        sync_method: The synchronization method for the table (e.g., 'autono', 'full').
                     If None, it will be looked up from SYNC_METHODS.

    Returns:
        The SQL query string.
    """
    if not select_columns:
        # Fallback or error if no columns are specified, though this shouldn't happen
        # if sync_table correctly passes the source_column_names.
        log_print(f"Warning: No columns specified for SELECT in build_query for table '{table_name}'. Defaulting to SELECT * (not recommended).", level="warning")
        select_columns_str = "*"
    else:
        select_columns_str = ", ".join([f"[{col}]" for col in select_columns])

    batch_size = BATCH_SIZE_MAP.get(table_name.lower(), DEFAULT_BATCH_SIZE)
    
    # If sync_method is not passed, determine it from SYNC_METHODS
    if sync_method is None:
        sync_method = SYNC_METHODS.get(table_name.lower(), 'autono') # Default to 'autono'

    # Ensure watermark_column is valid for ORDER BY, especially if it might contain spaces or special chars
    # (though column names usually don't). The f-string with [{watermark_column}] handles basic cases.

    if sync_method == 'full':
        # For 'full' sync, we select all specified columns and order by the watermark_column (which is typically the PK).
        # No TOP N or WHERE clause based on last_synced_value here, as 'full' implies fetching all.
        # However, to prevent memory issues with very large 'full' sync tables,
        # a TOP N without WHERE is still applied. The loop in sync_table will continue
        # if it's designed to handle multiple batches even for 'full' sync (which it is).
        # The 'full' sync logic in sync_table breaks after one batch, assuming that batch is the whole table.
        # If we want true "all rows" for full sync in one go, remove TOP.
        # For consistency with batching, TOP is kept.
        # The `pk_col` argument in the original `common.build_query` was used for ORDER BY in full sync.
        # We now use `watermark_column` for this purpose.
        return f"SELECT TOP {batch_size} {select_columns_str} FROM [{table_name}] ORDER BY [{watermark_column}]"

    # For incremental sync methods ('autono', 'timestamp', 'hybrid', or custom column name)
    conditions = []
    current_time_cutoff_str = (datetime.now() - timedelta(days=SYNC_LOOKBACK_DAYS)).strftime('%Y-%m-%d %H:%M:%S') # More precise cutoff

    if sync_method in ('autono', 'hybrid') or watermark_column not in ('TrnDate', 'VoucherDate'): # If it's a PK-like watermark
        # Ensure last_synced_value is appropriately quoted if it's a string type,
        # but not if it's numeric. This requires knowing the data type of watermark_column.
        # For simplicity, the original code quoted it. This is safer for nvarchar PKs.
        # If watermark_column is numeric, the quotes might be benign or cause issues depending on DB.
        # Assuming watermark_column values passed as last_synced_value are strings that SQL Server can compare.
        conditions.append(f"[{watermark_column}] > '{last_synced_value}'")

    if sync_method in ('timestamp', 'hybrid'):
        # Determine the actual timestamp column name based on table, if not directly the watermark_column
        # This logic needs to be robust. If watermark_column IS the timestamp column, this is simpler.
        timestamp_col_for_condition = None
        if table_name.lower() in ('saledetail', 'saleheader') and 'TrnDate' in select_columns:
            timestamp_col_for_condition = 'TrnDate'
        elif table_name.lower() == 'debitheader' and 'VoucherDate' in select_columns:
            timestamp_col_for_condition = 'VoucherDate'
        elif watermark_column in select_columns and SYNC_METHODS.get(table_name.lower()) == 'timestamp': # If watermark_column is the timestamp column
            timestamp_col_for_condition = watermark_column

        if timestamp_col_for_condition:
            conditions.append(f"[{timestamp_col_for_condition}] >= '{current_time_cutoff_str}'")
        else:
            log_print(f"Warning: Timestamp column for 'timestamp'/'hybrid' sync method not clearly identified for table '{table_name}'. "
                      f"Timestamp condition might be missing or incorrect. Watermark col: {watermark_column}", level="warning")


    if not conditions:
        # This might happen if sync_method is misconfigured or for a new table with '0' last_synced_value
        # and the method isn't 'autono' or 'timestamp'.
        # To be safe, if no conditions, fetch all (respecting batch_size).
        log_print(f"Warning: No WHERE conditions generated for incremental sync of table '{table_name}' (method: {sync_method}, last_val: {last_synced_value}). "
                  f"Query will fetch starting from the beginning, ordered by {watermark_column}.", level="warning")
        return f"SELECT TOP {batch_size} {select_columns_str} FROM [{table_name}] ORDER BY [{watermark_column}]"

    where_clause = ' AND '.join(conditions)
    return f"SELECT TOP {batch_size} {select_columns_str} FROM [{table_name}] WHERE {where_clause} ORDER BY [{watermark_column}]"
