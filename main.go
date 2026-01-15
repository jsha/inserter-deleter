package main

import (
	"database/sql"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	_ "embed"

	_ "github.com/go-sql-driver/mysql"
)

//go:embed schema.sql
var SCHEMA string

//go:embed schema.sql
var SCHEMA_NO_SECONDARY_INDEXES string

var (
	inserts uint64
	deletes uint64
)

type deleteRange struct {
	minID int64
	maxID int64
}

func main() {
	dsn := flag.String("dsn", "", "MySQL DSN (data source name)")
	numInserters := flag.Int("num-inserters", 1, "Number of inserter goroutines")
	totalInserts := flag.Uint64("total-inserts", 100000000, "Total number of inserts to perform")
	numDeleters := flag.Int("num-deleters", 1, "Number of deleter goroutines")
	chunkSize := flag.Int("chunk-size", 100, "Number of rows each deleter should delete per statement")
	noSecondaryIndexes := flag.Bool("no-secondary-indexes", false, "Use schema without secondary indexes")
	flag.Parse()

	if *dsn == "" {
		log.Fatal("DSN is required. Use -dsn flag to specify MySQL connection string")
	}

	// Connect to MySQL
	db, err := sql.Open("mysql", *dsn)
	if err != nil {
		log.Fatalf("Failed to open database: %v", err)
	}
	defer db.Close()

	// Configure connection pool for high concurrency
	db.SetMaxOpenConns(250) // Allow more open connections
	db.SetMaxIdleConns(250) // Keep many idle connections ready
	db.SetConnMaxLifetime(time.Minute * 5)

	for i := 0; i < 5; i++ {
		err := db.Ping()
		if err == nil {
			break
		}
		if i == 4 {
			log.Fatalf("Failed to ping database: %v", err)
		}
	}

	// Ensure table exists
	if err := ensureTable(db, *noSecondaryIndexes); err != nil {
		log.Fatalf("Failed to ensure table exists: %v", err)
	}

	var mysqlDataWrittenInitial uint64
	err = db.QueryRow("SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_data_written'").Scan(&mysqlDataWrittenInitial)
	if err != nil {
		log.Printf("Warning: Failed to query MySQL data write stats: %v", err)
	}

	start := time.Now()

	// Start stats printer
	done := make(chan bool)
	go statsPrinter(db, done)

	var wg sync.WaitGroup

	// Start inserters
	for i := 0; i < *numInserters; i++ {
		wg.Go(func() {
			inserter(db, i, *totalInserts)
		})
	}

	time.Sleep(time.Second * 1)
	wg.Wait()

	log.Println("Finished inserting, waiting for mysql writes to level off")

	mysqlDataWrittenAfterInserts, err := dataWritten(db)
	if err != nil {
		log.Printf("Warning: Failed to query MySQL data write stats: %v", err)
	}
	for {
		time.Sleep(time.Second * 2)
		dataWritten, err := dataWritten(db)
		if err != nil {
			log.Printf("Warning: Failed to query MySQL data write stats: %v", err)
		}
		if dataWritten == mysqlDataWrittenAfterInserts {
			break
		}
		mysqlDataWrittenAfterInserts = dataWritten
	}

	insertsDone := time.Now()

	// Start delete coordinator and deleters
	deleteQueue := make(chan deleteRange, 100) // Buffered channel for ID ranges to delete
	if *numDeleters > 0 {
		wg.Go(func() {
			deleteCoordinator(db, deleteQueue, *chunkSize)
		})

		for i := 0; i < *numDeleters; i++ {
			wg.Go(func() {
				deleter(db, i, deleteQueue)
				log.Println("deleter done")
			})
		}
	}

	wg.Wait()
	//select {}

	log.Println("Done, sleeping before exiting to observe any residual writes")

	mysqlDataWrittenAfterDeletes, err := dataWritten(db)
	if err != nil {
		log.Printf("Warning: Failed to query MySQL data write stats: %v", err)
	}
	for {
		time.Sleep(time.Second * 2)
		dataWritten, err := dataWritten(db)
		if err != nil {
			log.Printf("Warning: Failed to query MySQL data write stats: %v", err)
		}
		if dataWritten == mysqlDataWrittenAfterDeletes {
			break
		}
		mysqlDataWrittenAfterDeletes = dataWritten
	}

	deletesDone := time.Now()

	insertsDelta := mysqlDataWrittenAfterInserts - mysqlDataWrittenInitial
	deletesDelta := mysqlDataWrittenAfterDeletes - mysqlDataWrittenAfterInserts

	insertsTime := insertsDone.Sub(start)
	deletesTime := deletesDone.Sub(insertsDone)
	log.Printf("MySQL data written for inserts: %dMB, deletes: %dMB. Chunk size: %d. Total inserts: %d, Inserts/s: %.2f, Deletes/s: %.2f\n",
		insertsDelta/(1024*1024), deletesDelta/(1024*1024), *chunkSize, *totalInserts, float64(*totalInserts)/insertsTime.Seconds(), float64(*totalInserts)/deletesTime.Seconds())
	fmt.Printf("%t, %d, %d, %d, %d\n", *noSecondaryIndexes, insertsDelta/(1024*1024), deletesDelta/(1024*1024), *chunkSize, *totalInserts)
}

func dataWritten(db *sql.DB) (uint64, error) {
	var mysqlDataWritten uint64
	err := db.QueryRow("SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_data_written'").Scan(&mysqlDataWritten)
	if err != nil {
		return 0, err
	}
	return mysqlDataWritten, nil
}

func bufferPoolPercentFull(db *sql.DB) (uint64, error) {
	var percent float64
	err := db.QueryRow(`
SELECT (VARIABLE_VALUE * 100.0 / @@innodb_buffer_pool_size)
FROM performance_schema.global_status
WHERE VARIABLE_NAME = 'Innodb_buffer_pool_pages_dirty';
`).Scan(&percent)
	if err != nil {
		return 0, err
	}
	return uint64(percent), nil
}

func ensureTable(db *sql.DB, noSecondaryIndexes bool) error {
	// Check if table exists
	var tableExists int
	err := db.QueryRow("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'test_table'").Scan(&tableExists)
	if err != nil {
		return fmt.Errorf("failed to check table existence: %w", err)
	}

	if tableExists == 0 {
		schema := SCHEMA
		if noSecondaryIndexes {
			schema = SCHEMA_NO_SECONDARY_INDEXES
		}
		// Create table
		_, err = db.Exec(schema)
		if err != nil {
			return fmt.Errorf("failed to create table: %w", err)
		}
		log.Println("Created table")
	} else {
		log.Println("Table already exists")
	}
	return nil
}

func inserter(db *sql.DB, id int, totalInserts uint64) {
	// Generate arbitrary data for blob (200 bytes)
	data := make([]byte, 200)
	for i := range data {
		data[i] = byte(i % 256)
	}

	for {
		_, err := db.Exec(`INSERT INTO test_table (
			identifierType, identifierValue, registrationID, status, expires, challenges, attempted, attemptedAt, token, validationError, validationRecord)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?,?, ?)`,
			1, "test", rand.Int(), 3, time.Now().Add(time.Hour), 7, 1, time.Now(), "randomToken", "", data)
		if err != nil {
			log.Printf("Inserter %d error: %v", id, err)
			time.Sleep(100 * time.Millisecond)
			continue
		}
		atomic.AddUint64(&inserts, 1)
		inserted := atomic.LoadUint64(&inserts)
		if inserted > totalInserts {
			log.Println("Inserted", inserted, "rows")
			break
		}
	}
}

func deleteCoordinator(db *sql.DB, deleteQueue chan<- deleteRange, chunkSize int) {
	var lastMaxID int64 = -1 // Track the last maxID we allocated to ensure non-overlapping ranges

	for {
		var minID int64

		// If we have a lastMaxID, start from the next ID after it
		// Otherwise, find the current minimum ID
		if lastMaxID >= 0 {
			minID = lastMaxID + 1
		} else {
			var minIDNull sql.NullInt64
			log.Print("selecting more work")
			err := db.QueryRow("SELECT MIN(id) FROM test_table").Scan(&minIDNull)
			if err != nil {
				log.Printf("Delete coordinator error finding min ID: %v", err)
				time.Sleep(100 * time.Millisecond)
				continue
			}
			if !minIDNull.Valid {
				// No rows exist, return
				close(deleteQueue)
				return
			}
			minID = minIDNull.Int64
		}

		// Find the maximum ID in this chunk (chunkSize rows starting from minID)
		// Query for the id at offset chunkSize-1 (0-indexed) or get max if fewer rows
		offset := chunkSize - 1
		var maxID sql.NullInt64
		err := db.QueryRow("SELECT id FROM test_table WHERE id >= ? ORDER BY id LIMIT ?, 1", minID, offset).Scan(&maxID)
		if err != nil {
			if err == sql.ErrNoRows {
				// Fewer than chunkSize rows remain, check if any rows exist >= minID
				var maxIDNull sql.NullInt64
				err = db.QueryRow("SELECT MAX(id) FROM test_table WHERE id >= ?", minID).Scan(&maxIDNull)
				if err != nil {
					log.Printf("Delete coordinator error finding max ID: %v", err)
					time.Sleep(100 * time.Millisecond)
					continue
				}
				if !maxIDNull.Valid {
					// No rows found starting from minID, reset and start over
					lastMaxID = -1
					time.Sleep(10 * time.Millisecond)
					continue
				}
				maxID = maxIDNull
			} else {
				log.Printf("Delete coordinator error finding max ID in chunk: %v", err)
				time.Sleep(100 * time.Millisecond)
				continue
			}
		}

		// Ensure maxID is valid and >= minID
		if !maxID.Valid || maxID.Int64 < minID {
			// Invalid range, reset and try again
			lastMaxID = -1
			time.Sleep(10 * time.Millisecond)
			continue
		}

		// Send range to delete queue (non-blocking)
		dr := deleteRange{minID: minID, maxID: maxID.Int64}
		select {
		case deleteQueue <- dr:
			// Successfully queued - update lastMaxID to ensure next chunk is non-overlapping
			lastMaxID = maxID.Int64
		default:
			// Queue is full, wait a bit before trying again
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func deleter(db *sql.DB, id int, deleteQueue <-chan deleteRange) {
	for dr := range deleteQueue {
		start := time.Now()
		result, err := db.Exec("DELETE FROM test_table WHERE id >= ? AND id <= ?", dr.minID, dr.maxID)
		if err != nil {
			log.Printf("Deleter %d error deleting range [%d, %d]: %v", id, dr.minID, dr.maxID, err)
			time.Sleep(100 * time.Millisecond)
			continue
		}

		rowsAffected, _ := result.RowsAffected()
		if rowsAffected > 0 {
			atomic.AddUint64(&deletes, uint64(rowsAffected))
		}
		log.Printf("deleted %d rows in %s\n", rowsAffected, time.Since(start))
	}
}

func statsPrinter(db *sql.DB, done chan bool) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	var lastInserts uint64
	var lastDeletes uint64
	var lastMySQLDataWritten uint64

	for {
		select {
		case <-ticker.C:
			currentInserts := atomic.LoadUint64(&inserts)
			currentDeletes := atomic.LoadUint64(&deletes)

			insertsPerSec := float64(currentInserts-lastInserts) / 1.0
			deletesPerSec := float64(currentDeletes-lastDeletes) / 1.0

			// Query MySQL for data write statistics (bytes written to disk)
			var mysqlDataWritten uint64
			err := db.QueryRow("SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Innodb_data_written'").Scan(&mysqlDataWritten)
			if err != nil {
				log.Printf("Warning: Failed to query MySQL data write stats: %v", err)
				mysqlDataWritten = lastMySQLDataWritten
			}

			mysqlDataWrittenPerSec := float64(mysqlDataWritten-lastMySQLDataWritten) / 1.0

			percentFull, err := bufferPoolPercentFull(db)
			if err != nil {
				log.Printf("Warning: Failed to query MySQL data write stats: %v", err)
			}

			log.Printf("Stats: %.2f inserts/sec, %.2f deletes/sec, MySQL data writes: %.2f MB/sec, buffer pool %d%% full\n",
				insertsPerSec, deletesPerSec, mysqlDataWrittenPerSec/(1024*1024), percentFull)

			lastInserts = currentInserts
			lastDeletes = currentDeletes
			lastMySQLDataWritten = mysqlDataWritten
		case <-done:
			return
		}
	}
}
