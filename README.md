# pg-exporter

PostgreSQL Large Table CSV Exporter — exports large tables in batches using server-side cursors with progress tracking and minimal database impact.

## Features

- 📦 **Batch processing** — fetches rows in configurable batch sizes to avoid memory issues
- 📅 **Month-by-month chunking** — queries data one month at a time, reducing DB load
- 📊 **Progress tracking** — real-time speed, ETA, and row count reporting
- 📁 **Split per year** — optionally creates separate CSV files per year
- 🔒 **Read-only transactions** — uses `READ COMMITTED` + `READ ONLY` to avoid locks
- 🛑 **Graceful shutdown** — handles `SIGINT`/`SIGTERM` and saves partial progress
- 🆔 **UUID support** — exports UUID columns as human-readable strings (not raw bytes)
- 📝 **Double-quoted CSV** — all fields are wrapped in double quotes (RFC 4180)

## Prerequisites

- Go 1.23+ (for building from source)
- Access to a PostgreSQL database

## Installation

### Build from source

```bash
cd pg-exporter
go build -o pg-exporter .
```

The binary `pg-exporter` will be created in the current directory.

## Usage

```bash
./pg-exporter [flags]
```

### Required Flags

| Flag | Description | Example |
|------|-------------|---------|
| `-db` | PostgreSQL connection URL | `postgres://user:pass@host:5432/dbname` |

> [!NOTE]
> If `-db` is not provided, the tool will fall back to the `DATABASE_URL` environment variable.

### Query Flags

| Flag | Default | Description |
|------|---------|-------------|
| `-table` | `orders` | Table name to export |
| `-date-column` | `created_at` | Date/timestamp column used for range filtering |
| `-columns` | `*` | Comma-separated column list, or `*` for all columns |
| `-where` | _(empty)_ | Additional WHERE clause filter |
| `-start-year` | `2022` | Start year (inclusive) |
| `-end-year` | `2025` | End year (inclusive) |
| `-order-by` | _(same as date-column)_ | Column used for ORDER BY |
| `-batch-size` | `50000` | Number of rows per batch fetch (minimum: 1000) |

### Output Flags

| Flag | Default | Description |
|------|---------|-------------|
| `-output` | `.` | Output directory for CSV files |
| `-prefix` | `export` | File name prefix |
| `-split-per-year` | `true` | Create separate CSV file per year |

### Performance Flags

| Flag | Default | Description |
|------|---------|-------------|
| `-max-conn` | `2` | Maximum DB connections (keep low to avoid DB load) |
| `-timeout` | `10m` | Statement timeout per query |

### Behavior Flags

| Flag | Default | Description |
|------|---------|-------------|
| `-date-unix` | `false` | Set if the date column stores Unix timestamp (integer epoch seconds) |
| `-dry-run` | `false` | Show queries and estimated counts without actually exporting |
| `-verbose` | `false` | Show detailed progress per batch |

## Examples

### Basic Export

Export all columns from `orders` table, years 2022–2025:

```bash
./pg-exporter \
  -db "postgres://user:pass@localhost:5432/mydb?sslmode=disable" \
  -table orders \
  -start-year 2022 \
  -end-year 2025 \
  -output ./exports
```

This creates:
```
exports/
├── export_2022.csv
├── export_2023.csv
├── export_2024.csv
└── export_2025.csv
```

### Export Specific Columns

```bash
./pg-exporter \
  -db "postgres://user:pass@localhost:5432/mydb?sslmode=disable" \
  -table orders \
  -columns "id,order_number,status,total_amount,created_at" \
  -start-year 2024 \
  -end-year 2024 \
  -output ./exports
```

### Export with Filter

```bash
./pg-exporter \
  -db "postgres://user:pass@localhost:5432/mydb?sslmode=disable" \
  -table orders \
  -where "status = 'completed'" \
  -start-year 2023 \
  -end-year 2025 \
  -output ./exports
```

### Single File (No Year Splitting)

```bash
./pg-exporter \
  -db "postgres://user:pass@localhost:5432/mydb?sslmode=disable" \
  -table orders \
  -split-per-year=false \
  -start-year 2022 \
  -end-year 2025 \
  -output ./exports
```

This creates a single file: `exports/export_2022_2025.csv`

### Dry Run (Preview Queries)

```bash
./pg-exporter \
  -db "postgres://user:pass@localhost:5432/mydb?sslmode=disable" \
  -table orders \
  -dry-run
```

### Using Environment Variable for DB Connection

```bash
export DATABASE_URL="postgres://user:pass@localhost:5432/mydb?sslmode=disable"

./pg-exporter \
  -table audit_logs \
  -date-column event_time \
  -start-year 2023 \
  -end-year 2025 \
  -output ./exports
```

### Export with Unix Timestamp Column

For tables where the date column stores integer epoch seconds:

```bash
./pg-exporter \
  -db "postgres://user:pass@localhost:5432/mydb?sslmode=disable" \
  -table events \
  -date-column event_timestamp \
  -date-unix \
  -start-year 2024 \
  -end-year 2025 \
  -output ./exports
```

### Verbose Mode (Detailed Batch Progress)

```bash
./pg-exporter \
  -db "postgres://user:pass@localhost:5432/mydb?sslmode=disable" \
  -table orders \
  -verbose \
  -batch-size 100000 \
  -output ./exports
```

### Production Database (Conservative Settings)

For large production databases, use conservative settings to minimize impact:

```bash
./pg-exporter \
  -db "postgres://readonly-user:pass@db-replica:5432/mydb?sslmode=require" \
  -table orders \
  -max-conn 1 \
  -batch-size 25000 \
  -timeout 30m \
  -start-year 2022 \
  -end-year 2025 \
  -output ./exports \
  -verbose
```

> [!TIP]
> Use a **read replica** connection whenever possible to avoid impacting the primary database.

## Output Format

### CSV Format

- All fields are wrapped in **double quotes** (`"..."`)
- Double quotes inside values are escaped as `""` (RFC 4180 compliant)
- Fields are separated by commas
- Lines are separated by newline (`\n`)

Example output:

```csv
"id","order_number","status","total_amount","created_at"
"550e8400-e29b-41d4-a716-446655440000","ORD-2024-001","completed","150000","2024-01-15T10:30:00Z"
"6ba7b810-9dad-11d1-80b4-00c04fd430c8","ORD-2024-002","pending","75000","2024-01-16T08:15:00Z"
```

### UUID Handling

UUID columns are automatically converted from binary representation to standard string format:

```
Before: \x550e8400e29b41d4a716446655440000  (raw bytes)
After:  550e8400-e29b-41d4-a716-446655440000  (string)
```

### Data Type Formatting

| PostgreSQL Type | CSV Output Format | Example |
|-----------------|-------------------|---------|
| `UUID` | `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx` | `550e8400-e29b-41d4-a716-446655440000` |
| `TIMESTAMP` | RFC 3339 | `2024-01-15T10:30:00Z` |
| `BOOLEAN` | `true` / `false` | `true` |
| `NULL` | _(empty)_ | `""` |
| `TEXT`, `VARCHAR` | As-is | `hello world` |
| `INTEGER`, `BIGINT` | As-is | `12345` |

## Progress Output

During export, the tool shows real-time progress:

```
🔌 Connecting to database...
✅ Connected successfully
📅 Processing 48 months (2022-2025)
📊 Estimating row counts...
  📌 2022: ~1,234,567 rows
  📌 2023: ~2,345,678 rows
  📌 2024: ~3,456,789 rows
  📌 2025: ~890,123 rows
  📌 Total: ~7,927,157 rows

── [1/48] Exporting 2022-01 ──
  📁 Created ./exports/export_2022.csv
  ✅ 95,432 rows | Total: 95,432 | Speed: 48,231 rows/s | Elapsed: 1s | ETA: 2m 43s

── [2/48] Exporting 2022-02 ──
  ✅ 87,654 rows | Total: 183,086 | Speed: 45,771 rows/s | Elapsed: 4s | ETA: 2m 41s
...

╔══════════════════════════════════════════════════════╗
║                  EXPORT COMPLETE                     ║
╠══════════════════════════════════════════════════════╣
║  Total Rows:    7,927,157
║  Total Time:    2m 52s
║  Avg Speed:     46,102 rows/sec
║  Files:
║    2022: 1,234,567 rows (245.32 MB)
║    2023: 2,345,678 rows (467.89 MB)
║    2024: 3,456,789 rows (689.12 MB)
║    2025: 890,123 rows (178.45 MB)
╚══════════════════════════════════════════════════════╝
```

## Graceful Shutdown

Press `Ctrl+C` during export to trigger graceful shutdown. The tool will:

1. Stop fetching new rows
2. Flush any buffered data to disk
3. Close CSV files properly
4. Exit with status code 1

> [!WARNING]
> Partial CSV files will remain on disk after interruption. They contain valid data up to the point of interruption but may not include all months.

## Troubleshooting

### Connection Refused

```
❌ Export failed: connect to database: ...connection refused
```

- Verify the database host, port, and credentials
- Check if the database is accepting connections
- Ensure `sslmode` matches your server configuration

### Statement Timeout

```
❌ Export failed: execute query: ...statement timeout
```

Increase the timeout:
```bash
./pg-exporter -timeout 30m ...
```

### Out of Memory

If the tool uses too much memory, reduce the batch size:
```bash
./pg-exporter -batch-size 10000 ...
```

### Slow Export Speed

- Use a **read replica** instead of the primary database
- Ensure the date column has an **index**
- Reduce `-max-conn` to `1` if the database is under heavy load
- Consider exporting during off-peak hours
