package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Config holds all export configuration.
type Config struct {
	// Database
	DatabaseURL string

	// Query
	TableName      string
	DateColumn     string
	Columns        string // comma-separated, "*" for all
	ExtraWhere     string // additional WHERE clause
	StartYear      int
	EndYear        int
	OrderByColumn  string
	BatchSize      int

	// Output
	OutputDir      string
	FilePrefix     string
	SplitPerYear   bool

	// Performance
	MaxConnections int
	StatementTimeout time.Duration

	// Behavior
	DateIsUnix bool // true if date column stores Unix timestamp (integer)
	DryRun     bool
	Verbose    bool
}

// MonthRange defines a processing chunk.
type MonthRange struct {
	Year  int
	Month int
	Start time.Time
	End   time.Time
}

// ExportStats tracks progress.
type ExportStats struct {
	TotalRows      int64
	CurrentRows    int64
	StartTime      time.Time
	LastReportTime time.Time
	LastReportRows int64
}

func main() {
	cfg := parseFlags()

	if err := validateConfig(cfg); err != nil {
		log.Fatalf("❌ Invalid config: %v", err)
	}

	// Handle graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		log.Printf("\n⚠️  Received signal %v, shutting down gracefully...", sig)
		cancel()
	}()

	if err := run(ctx, cfg); err != nil {
		if ctx.Err() != nil {
			log.Println("🛑 Export interrupted by user. Partial files may exist.")
			os.Exit(1)
		}
		log.Fatalf("❌ Export failed: %v", err)
	}
}

func parseFlags() *Config {
	cfg := &Config{}

	flag.StringVar(&cfg.DatabaseURL, "db", "", "PostgreSQL connection URL (e.g., postgres://user:pass@host:5432/dbname)")
	flag.StringVar(&cfg.TableName, "table", "orders", "Table name to export")
	flag.StringVar(&cfg.DateColumn, "date-column", "created_at", "Date/timestamp column for range filtering")
	flag.StringVar(&cfg.Columns, "columns", "*", "Comma-separated column list, or * for all")
	flag.StringVar(&cfg.ExtraWhere, "where", "", "Additional WHERE clause (e.g., \"status = 'completed'\")")
	flag.IntVar(&cfg.StartYear, "start-year", 2022, "Start year (inclusive)")
	flag.IntVar(&cfg.EndYear, "end-year", 2025, "End year (inclusive)")
	flag.StringVar(&cfg.OrderByColumn, "order-by", "", "ORDER BY column (default: same as date-column)")
	flag.IntVar(&cfg.BatchSize, "batch-size", 50000, "Number of rows per cursor fetch")

	flag.StringVar(&cfg.OutputDir, "output", ".", "Output directory for CSV files")
	flag.StringVar(&cfg.FilePrefix, "prefix", "export", "File name prefix")
	flag.BoolVar(&cfg.SplitPerYear, "split-per-year", true, "Create separate CSV per year")

	flag.IntVar(&cfg.MaxConnections, "max-conn", 2, "Maximum DB connections (keep low to avoid DB load)")
	flag.DurationVar(&cfg.StatementTimeout, "timeout", 10*time.Minute, "Statement timeout per query")

	flag.BoolVar(&cfg.DateIsUnix, "date-unix", false, "Set if date column stores Unix timestamp (integer epoch seconds)")
	flag.BoolVar(&cfg.DryRun, "dry-run", false, "Show queries and estimated counts without exporting")
	flag.BoolVar(&cfg.Verbose, "verbose", false, "Show detailed progress per batch")

	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, `
╔══════════════════════════════════════════════════════════════╗
║            PostgreSQL Large Table CSV Exporter               ║
║                                                              ║
║  Exports large tables in batches using server-side cursors   ║
║  with progress tracking and minimal database impact.         ║
╚══════════════════════════════════════════════════════════════╝

Usage: pg-exporter [flags]

Example:
  pg-exporter \
    -db "postgres://user:pass@localhost:5432/mydb?sslmode=disable" \
    -table orders \
    -date-column created_at \
    -columns "id,order_number,status,total_amount,created_at" \
    -start-year 2022 \
    -end-year 2025 \
    -batch-size 50000 \
    -output ./exports

Flags:
`)
		flag.PrintDefaults()
	}

	flag.Parse()
	return cfg
}

func validateConfig(cfg *Config) error {
	if cfg.DatabaseURL == "" {
		// Try from env
		cfg.DatabaseURL = os.Getenv("DATABASE_URL")
		if cfg.DatabaseURL == "" {
			return fmt.Errorf("database URL is required (-db flag or DATABASE_URL env)")
		}
	}
	if cfg.TableName == "" {
		return fmt.Errorf("table name is required (-table flag)")
	}
	if cfg.StartYear > cfg.EndYear {
		return fmt.Errorf("start-year (%d) must be <= end-year (%d)", cfg.StartYear, cfg.EndYear)
	}
	if cfg.BatchSize < 1000 {
		return fmt.Errorf("batch-size must be at least 1000")
	}
	if cfg.OrderByColumn == "" {
		cfg.OrderByColumn = cfg.DateColumn
	}
	return nil
}

func run(ctx context.Context, cfg *Config) error {
	// ─── 1. Connect ─────────────────────────────────────────────
	log.Println("🔌 Connecting to database...")

	poolCfg, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("parse connection string: %w", err)
	}

	poolCfg.MaxConns = int32(cfg.MaxConnections)
	poolCfg.MinConns = 1

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return fmt.Errorf("connect to database: %w", err)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("ping database: %w", err)
	}
	log.Println("✅ Connected successfully")

	// ─── 2. Ensure output directory ─────────────────────────────
	if err := os.MkdirAll(cfg.OutputDir, 0o755); err != nil {
		return fmt.Errorf("create output dir: %w", err)
	}

	// ─── 3. Build month ranges ──────────────────────────────────
	months := buildMonthRanges(cfg.StartYear, cfg.EndYear)
	log.Printf("📅 Processing %d months (%d-%d)\n", len(months), cfg.StartYear, cfg.EndYear)

	// ─── 4. Estimate row counts per year ────────────────────────
	log.Println("📊 Estimating row counts...")
	yearCounts := make(map[int]int64)
	totalEstimate := int64(0)

	for year := cfg.StartYear; year <= cfg.EndYear; year++ {
		count, err := estimateCount(ctx, pool, cfg, year)
		if err != nil {
			log.Printf("  ⚠️  Could not estimate %d: %v (will proceed anyway)", year, err)
			continue
		}
		yearCounts[year] = count
		totalEstimate += count
		log.Printf("  📌 %d: ~%s rows", year, formatNumber(count))
	}
	log.Printf("  📌 Total: ~%s rows\n", formatNumber(totalEstimate))

	if cfg.DryRun {
		log.Println("\n🏃 Dry run mode — showing sample queries:")
		for _, m := range months[:min(3, len(months))] {
			q := buildQuery(cfg, m)
			log.Printf("  %s\n", q)
		}
		log.Println("  ...")
		return nil
	}

	// ─── 5. Export ──────────────────────────────────────────────
	stats := &ExportStats{
		StartTime:      time.Now(),
		LastReportTime: time.Now(),
	}

	// Track CSV writers per year (for split-per-year mode)
	type yearWriter struct {
		file   *os.File
		buf    *bufio.Writer
		count  int64
	}
	writers := make(map[int]*yearWriter)
	defer func() {
		for _, w := range writers {
			w.buf.Flush()
			w.file.Close()
		}
	}()

	// Single writer for non-split mode
	var singleWriter *yearWriter

	headerWritten := make(map[int]bool)
	var columns []string

	for i, m := range months {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		monthLabel := fmt.Sprintf("%d-%02d", m.Year, m.Month)
		log.Printf("\n── [%d/%d] Exporting %s ──", i+1, len(months), monthLabel)

		// Get or create writer
		var w *yearWriter
		if cfg.SplitPerYear {
			var ok bool
			w, ok = writers[m.Year]
			if !ok {
				fname := filepath.Join(cfg.OutputDir, fmt.Sprintf("%s_%d.csv", cfg.FilePrefix, m.Year))
				f, err := os.Create(fname)
				if err != nil {
					return fmt.Errorf("create file %s: %w", fname, err)
				}
				w = &yearWriter{file: f, buf: bufio.NewWriterSize(f, 256*1024)}
				writers[m.Year] = w
				log.Printf("  📁 Created %s", fname)
			}
		} else {
			if singleWriter == nil {
				fname := filepath.Join(cfg.OutputDir, fmt.Sprintf("%s_%d_%d.csv", cfg.FilePrefix, cfg.StartYear, cfg.EndYear))
				f, err := os.Create(fname)
				if err != nil {
					return fmt.Errorf("create file %s: %w", fname, err)
				}
				singleWriter = &yearWriter{file: f, buf: bufio.NewWriterSize(f, 256*1024)}
				log.Printf("  📁 Created %s", fname)
			}
			w = singleWriter
		}

		// Export this month's data
		monthRows, err := exportMonth(ctx, pool, cfg, m, w.buf, &columns, headerWritten, stats)
		if err != nil {
			return fmt.Errorf("export %s: %w", monthLabel, err)
		}

		w.count += monthRows
		if err := w.buf.Flush(); err != nil {
			return fmt.Errorf("csv write error: %w", err)
		}

		// Progress report
		elapsed := time.Since(stats.StartTime)
		rowsPerSec := float64(stats.TotalRows) / elapsed.Seconds()
		remaining := int64(0)
		if totalEstimate > 0 && stats.TotalRows > 0 {
			remaining = totalEstimate - stats.TotalRows
		}
		eta := time.Duration(0)
		if rowsPerSec > 0 && remaining > 0 {
			eta = time.Duration(float64(remaining)/rowsPerSec) * time.Second
		}

		log.Printf("  ✅ %s rows | Total: %s | Speed: %s rows/s | Elapsed: %s | ETA: %s",
			formatNumber(monthRows),
			formatNumber(stats.TotalRows),
			formatNumber(int64(rowsPerSec)),
			formatDuration(elapsed),
			formatDuration(eta),
		)
	}

	// ─── 6. Summary ─────────────────────────────────────────────
	elapsed := time.Since(stats.StartTime)
	log.Println("\n╔══════════════════════════════════════════════════════╗")
	log.Println("║                  EXPORT COMPLETE                     ║")
	log.Println("╠══════════════════════════════════════════════════════╣")
	log.Printf("║  Total Rows:    %s", formatNumber(stats.TotalRows))
	log.Printf("║  Total Time:    %s", formatDuration(elapsed))
	log.Printf("║  Avg Speed:     %s rows/sec", formatNumber(int64(float64(stats.TotalRows)/elapsed.Seconds())))

	if cfg.SplitPerYear {
		log.Println("║  Files:")
		for year := cfg.StartYear; year <= cfg.EndYear; year++ {
			if w, ok := writers[year]; ok {
				fname := filepath.Join(cfg.OutputDir, fmt.Sprintf("%s_%d.csv", cfg.FilePrefix, year))
				info, _ := os.Stat(fname)
				size := "unknown"
				if info != nil {
					size = formatBytes(info.Size())
				}
				log.Printf("║    %d: %s rows (%s)", year, formatNumber(w.count), size)
			}
		}
	}
	log.Println("╚══════════════════════════════════════════════════════╝")

	return nil
}

func buildMonthRanges(startYear, endYear int) []MonthRange {
	var ranges []MonthRange
	for year := startYear; year <= endYear; year++ {
		for month := 1; month <= 12; month++ {
			start := time.Date(year, time.Month(month), 1, 0, 0, 0, 0, time.UTC)
			end := start.AddDate(0, 1, 0) // first day of next month
			ranges = append(ranges, MonthRange{
				Year:  year,
				Month: month,
				Start: start,
				End:   end,
			})
		}
	}
	return ranges
}

func estimateCount(ctx context.Context, pool *pgxpool.Pool, cfg *Config, year int) (int64, error) {
	start := time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(year+1, 1, 1, 0, 0, 0, 0, time.UTC)

	whereClause := fmt.Sprintf("WHERE %s >= $1 AND %s < $2", cfg.DateColumn, cfg.DateColumn)
	if cfg.ExtraWhere != "" {
		whereClause += " AND " + cfg.ExtraWhere
	}

	query := fmt.Sprintf("SELECT COUNT(*) FROM %s %s", cfg.TableName, whereClause)

	// Use Unix epoch (int64) if date column is integer-based
	var startParam, endParam interface{}
	if cfg.DateIsUnix {
		startParam = start.Unix()
		endParam = end.Unix()
	} else {
		startParam = start
		endParam = end
	}

	var count int64
	err := pool.QueryRow(ctx, query, startParam, endParam).Scan(&count)
	return count, err
}

func buildQuery(cfg *Config, m MonthRange) string {
	cols := cfg.Columns
	if cols == "" {
		cols = "*"
	}

	whereClause := fmt.Sprintf("WHERE %s >= $1 AND %s < $2", cfg.DateColumn, cfg.DateColumn)
	if cfg.ExtraWhere != "" {
		whereClause += " AND " + cfg.ExtraWhere
	}

	return fmt.Sprintf("SELECT %s FROM %s %s ORDER BY %s",
		cols, cfg.TableName, whereClause, cfg.OrderByColumn)
}

func exportMonth(
	ctx context.Context,
	pool *pgxpool.Pool,
	cfg *Config,
	m MonthRange,
	writer *bufio.Writer,
	columns *[]string,
	headerWritten map[int]bool,
	stats *ExportStats,
) (int64, error) {
	query := buildQuery(cfg, m)

	// Use a dedicated connection with transaction for server-side cursor
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return 0, fmt.Errorf("acquire connection: %w", err)
	}
	defer conn.Release()

	// Set statement timeout on this connection
	_, err = conn.Exec(ctx, fmt.Sprintf("SET statement_timeout = '%dms'", cfg.StatementTimeout.Milliseconds()))
	if err != nil {
		return 0, fmt.Errorf("set statement timeout: %w", err)
	}

	// Set work_mem lower to reduce DB memory usage
	_, err = conn.Exec(ctx, "SET work_mem = '64MB'")
	if err != nil {
		return 0, fmt.Errorf("set work_mem: %w", err)
	}

	// Begin read-only transaction for cursor
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.ReadCommitted,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return 0, fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	// Build query params — use Unix epoch if date column is integer-based
	var startParam, endParam interface{}
	if cfg.DateIsUnix {
		startParam = m.Start.Unix()
		endParam = m.End.Unix()
	} else {
		startParam = m.Start
		endParam = m.End
	}

	// Execute query
	rows, err := tx.Query(ctx, query, startParam, endParam)
	if err != nil {
		return 0, fmt.Errorf("execute query: %w", err)
	}
	defer rows.Close()

	// Get column names from result
	fieldDescs := rows.FieldDescriptions()
	if len(*columns) == 0 {
		for _, fd := range fieldDescs {
			*columns = append(*columns, fd.Name)
		}
	}

	// Write header if needed
	yearKey := m.Year
	if !cfg.SplitPerYear {
		yearKey = 0 // use 0 as key for single-file mode
	}
	if !headerWritten[yearKey] {
		if err := writeCSVRow(writer, *columns); err != nil {
			return 0, fmt.Errorf("write header: %w", err)
		}
		headerWritten[yearKey] = true
	}

	// Read and write rows in batches
	var monthRows int64
	batchCount := 0
	record := make([]string, len(fieldDescs))

	for rows.Next() {
		select {
		case <-ctx.Done():
			return monthRows, ctx.Err()
		default:
		}

		values, err := rows.Values()
		if err != nil {
			return monthRows, fmt.Errorf("read row: %w", err)
		}

		for i, v := range values {
			record[i] = formatValue(v)
		}

		if err := writeCSVRow(writer, record); err != nil {
			return monthRows, fmt.Errorf("write row: %w", err)
		}

		monthRows++
		stats.TotalRows++
		batchCount++

		// Flush and report every batch-size rows
		if batchCount >= cfg.BatchSize {
			if err := writer.Flush(); err != nil {
				return monthRows, fmt.Errorf("flush error: %w", err)
			}

			if cfg.Verbose {
				elapsed := time.Since(stats.LastReportTime)
				batchSpeed := float64(stats.TotalRows-stats.LastReportRows) / elapsed.Seconds()
				log.Printf("    📦 Batch: %s rows (%.0f rows/s)",
					formatNumber(monthRows), batchSpeed)
				stats.LastReportTime = time.Now()
				stats.LastReportRows = stats.TotalRows
			}
			batchCount = 0
		}
	}

	if err := rows.Err(); err != nil {
		return monthRows, fmt.Errorf("rows iteration error: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return monthRows, fmt.Errorf("commit transaction: %w", err)
	}

	return monthRows, nil
}

// writeCSVRow writes a single CSV row with all fields wrapped in double quotes.
// Internal double quotes in values are escaped by doubling them (RFC 4180).
func writeCSVRow(w *bufio.Writer, fields []string) error {
	for i, field := range fields {
		if i > 0 {
			w.WriteByte(',')
		}
		w.WriteByte('"')
		// Escape any double quotes inside the value by doubling them
		for j := 0; j < len(field); j++ {
			if field[j] == '"' {
				w.WriteString(`""`)
			} else {
				w.WriteByte(field[j])
			}
		}
		w.WriteByte('"')
	}
	_, err := w.WriteString("\n")
	return err
}

// formatUUID converts a 16-byte array to UUID string format.
// e.g., [16]byte → "550e8400-e29b-41d4-a716-446655440000"
func formatUUID(b [16]byte) string {
	h := hex.EncodeToString(b[:])
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

// formatValue converts a database value to its CSV string representation.
func formatValue(v interface{}) string {
	if v == nil {
		return ""
	}
	switch val := v.(type) {
	case time.Time:
		return val.Format(time.RFC3339)
	case [16]byte:
		// PostgreSQL UUID type — convert to string representation
		return formatUUID(val)
	case []byte:
		// Check if it looks like a 16-byte UUID
		if len(val) == 16 {
			var uuid [16]byte
			copy(uuid[:], val)
			return formatUUID(uuid)
		}
		return string(val)
	case string:
		return val
	case bool:
		if val {
			return "true"
		}
		return "false"
	default:
		return fmt.Sprintf("%v", val)
	}
}

// ─── Formatting helpers ──────────────────────────────────────────

func formatNumber(n int64) string {
	if n < 0 {
		return "-" + formatNumber(-n)
	}
	s := fmt.Sprintf("%d", n)
	if len(s) <= 3 {
		return s
	}
	var result strings.Builder
	remainder := len(s) % 3
	if remainder > 0 {
		result.WriteString(s[:remainder])
	}
	for i := remainder; i < len(s); i += 3 {
		if result.Len() > 0 {
			result.WriteByte(',')
		}
		result.WriteString(s[i : i+3])
	}
	return result.String()
}

func formatBytes(b int64) string {
	const (
		KB = 1024
		MB = 1024 * KB
		GB = 1024 * MB
	)
	switch {
	case b >= GB:
		return fmt.Sprintf("%.2f GB", float64(b)/float64(GB))
	case b >= MB:
		return fmt.Sprintf("%.2f MB", float64(b)/float64(MB))
	case b >= KB:
		return fmt.Sprintf("%.2f KB", float64(b)/float64(KB))
	default:
		return fmt.Sprintf("%d B", b)
	}
}

func formatDuration(d time.Duration) string {
	if d <= 0 {
		return "N/A"
	}
	hours := int(d.Hours())
	minutes := int(d.Minutes()) % 60
	seconds := int(d.Seconds()) % 60

	if hours > 0 {
		return fmt.Sprintf("%dh %dm %ds", hours, minutes, seconds)
	}
	if minutes > 0 {
		return fmt.Sprintf("%dm %ds", minutes, seconds)
	}
	return fmt.Sprintf("%ds", seconds)
}
