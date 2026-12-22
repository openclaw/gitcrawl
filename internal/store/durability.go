package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

func sqliteNotADatabase(err error) bool {
	var sqliteErr *sqlite.Error
	return errors.As(err, &sqliteErr) && sqliteErr.Code()&0xff == sqlite3.SQLITE_NOTADB
}

var darwinFullFlush atomic.Bool

func init() {
	darwinFullFlush.Store(!testing.Testing())
	sqlite.RegisterConnectionHook(func(conn sqlite.ExecQuerierContext, _ string) error {
		rows, err := conn.QueryContext(context.Background(), "PRAGMA synchronous", nil)
		if err != nil {
			if sqliteNotADatabase(err) {
				return nil
			}
			return fmt.Errorf("read SQLite commit durability: %w", err)
		}
		values := make([]driver.Value, 1)
		err = rows.Next(values)
		closeErr := rows.Close()
		if err != nil {
			if sqliteNotADatabase(err) {
				return nil
			}
			return fmt.Errorf("read SQLite commit durability row: %w", err)
		}
		if closeErr != nil {
			return fmt.Errorf("close SQLite commit durability row: %w", closeErr)
		}
		if level, ok := values[0].(int64); !ok || level < 2 {
			if _, err := conn.ExecContext(context.Background(), "PRAGMA synchronous=FULL", nil); err != nil {
				return fmt.Errorf("configure SQLite commit durability: %w", err)
			}
		}
		if runtime.GOOS == "darwin" && darwinFullFlush.Load() {
			for _, pragma := range []string{"PRAGMA fullfsync=ON", "PRAGMA checkpoint_fullfsync=ON"} {
				if _, err := conn.ExecContext(context.Background(), pragma, nil); err != nil {
					return fmt.Errorf("configure SQLite Darwin flush policy (%s): %w", pragma, err)
				}
			}
		}
		return nil
	})
}
