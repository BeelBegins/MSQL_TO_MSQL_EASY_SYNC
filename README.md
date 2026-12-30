DBSync (withsyncstatus)
=========================

A lightweight branch-to-target SQL Server synchronization tool that reads source/target connection details from `connection_strings.txt`, synchronizes configured tables from multiple source branches into per-branch target databases, and writes logs to the `log/` folder.

This README explains what the program does, configuration details, how to run it on Windows (PowerShell), and troubleshooting tips.

## What this project does

- Reads connection definitions (sources and one target) from `connection_strings.txt`.
- For each source branch it determines a branch identifier (attempts to read it from the `Logo` table and falls back to the server name), aligns schemas to the target, and upserts data using MERGE operations.
- Supports table-specific sync strategies (full, autono, timestamp, hybrid). Tables to sync and strategies are defined in `utils/common.py`.
- Runs in cycles with configurable intervals and a configurable allowed time window in `sync_config.py`.
- Logs details to `log/sync.log`, successes to `log/success.log`, and errors to `log/errors.log`.

## Prerequisites

- Python 3.11+ (project contains pyc files for 3.11–3.13, so use 3.11+).
- ODBC driver for SQL Server installed on the host (e.g., Microsoft ODBC Driver for SQL Server).
- Python package `pyodbc` (and any other DB helper packages used by `utils/db_utils.py`).

Optional but recommended:
- A virtual environment for Python.

## Recommended minimal dependencies

Create (or update) a `requirements.txt` with at least:

pyodbc

Install with PowerShell:

```powershell
python -m pip install -r requirements.txt
```

If you don't want to create `requirements.txt`, install directly:

```powershell
python -m pip install pyodbc
```

Note: On Windows you may need to install the Microsoft ODBC Driver for SQL Server manually and ensure the driver name matches the `pyodbc` connect string code in `utils/db_utils.py`.

## Configuration

1. connection_strings.txt

- Format per non-comment line (comma-separated): either 5 or 6 values.
  - 5-value format: Server,Database,Username,Password,Target
  - 6-value format: Server,Port,Database,Username,Password,Target

- Example lines (see `connection_strings.txt`):

  - `sto,8070,,sa,YourPassword,Yes`  (target marked with `Yes` in last column)
  - `askari-14,Inventory,sa,YourPassword,No`  (source marked `No`)

- Lines beginning with `#` are ignored.

- Exactly one connection should be marked as target (last column value containing `Yes`).

2. sync_config.py

- `allowed_start_time` and `allowed_end_time` control when sync cycles are allowed (24-hour HH:MM format). If both are equal the code currently treats that as "always allowed".
- Other future configuration can be added there (max retries, retry delay, etc.).

3. utils/common.py

- `TABLES_TO_SYNC`, `SYNC_METHODS`, `BATCH_SIZE_MAP`, and other constants live here. Adjust them to choose which tables to sync and how.

## How it works (high level)

- `main.py` is the entrypoint. It sets up logging, reads connection configs, and starts cycles.
- Each cycle: it loads connections, finds the target, then submits a parallel sync job for each source branch using a ThreadPoolExecutor.
- For each branch, tables defined in `TABLES_TO_SYNC` are synchronized concurrently (bounded by `MAX_CONCURRENT_TABLES_PER_BRANCH`).
- Data copy uses batch fetching and MERGE statements to upsert into per-branch target databases.
- The script traps SIGINT/SIGTERM for graceful shutdown; press Ctrl+C in the console to stop -- the app will attempt to finish currently running tasks and cancel queued ones.

## Running the program (PowerShell / Windows)

From the repository root (where `main.py` and `run_sync.bat` live):

1. Quick run (recommended from an activated virtualenv):

```powershell
# from d:\finalsynching\withsyncstatus
python main.py
```

2. Use the bundled batch file (double-click or run from cmd/powershell):

```powershell
.\run_sync.bat
```

Note: `run_sync.bat` simply changes to the script folder and runs `python main.py`. If `python` isn't in PATH, edit `run_sync.bat` to point to the full Python executable path.

## Logs

- Primary logs: `log/sync.log` (general info and debug)
- Success messages: `log/success.log`
- Errors: `log/errors.log`

Tail logs in PowerShell:

```powershell
Get-Content .\log\sync.log -Wait -Tail 200
```

## Troubleshooting

- "connection_strings.txt not found": ensure file exists in the same folder as `main.py`.
- pyodbc import error: install `pyodbc` and ensure an ODBC driver for SQL Server is present.
- Authentication / connectivity errors: verify server/port/database/username/password values and that the machine can reach the SQL Server instances.
- No target found: one line in `connection_strings.txt` must have the last column set to `Yes` (case-insensitive).
- Very large tables or memory issues: tune `BATCH_SIZE_MAP` in `utils/common.py`.

## Stopping the script

- Press Ctrl+C in the console where `main.py` is running. The script will log that a shutdown was requested and will attempt to stop gracefully.

## Next steps / improvements (optional)

- Add a `requirements.txt` and lock file.
- Add a small health-check script to run a dry-run against a single configured source and target.
- Add unit tests around `utils/sync_utils.load_connections` and `utils/common.build_query`.

## Where to look in the code

- `main.py` — entrypoint and main loop
- `sync_config.py` — allowed window and related settings
- `connection_strings.txt` — connection definitions
- `utils/common.py` — logging helper, table list, sync methods, query builder
- `utils/sync_utils.py` — core sync logic (branch/table sync, upsert and watermark logic)
- `utils/db_utils.py` — database helpers (connect, schema, meta table management)

If you'd like, I can also:
- Add a `requirements.txt` and a small `check_env.ps1` PowerShell script to verify Python and `pyodbc` are installed.
- Provide an example `connection_strings.example.txt` with placeholders and instructions for securing credentials.

---

Created by assistant to help document and run the project locally.
