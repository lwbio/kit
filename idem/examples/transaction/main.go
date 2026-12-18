// This example commits a business write and replays its result.
package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/lwbio/kit/idem"
	"github.com/lwbio/kit/transaction"
	sqltx "github.com/lwbio/kit/transaction/sql"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := sql.Open("mysql", "demo:demo@tcp(127.0.0.1:18306)/demo?parseTime=true")
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1) // Keep the temporary table on the same connection.
	tx, err := sqltx.New(db, transaction.MySQL)
	if err != nil {
		return err
	}
	if err := idem.Migrate(ctx, tx); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, "CREATE TEMPORARY TABLE orders_demo (id BIGINT AUTO_INCREMENT PRIMARY KEY, sku VARCHAR(64))"); err != nil {
		return err
	}

	executor := idem.SQL(tx)
	request := idem.Request{ID: idem.NewRequestID(), Operation: "CreateOrder", Fingerprint: "sku-1"}
	create := func(ctx context.Context) (int64, error) {
		result, err := tx.ExecContext(ctx, "INSERT INTO orders_demo (sku) VALUES (?)", "sku-1")
		if err != nil {
			return 0, err
		}
		return result.LastInsertId()
	}
	for _, want := range []bool{false, true} {
		id, replayed, err := idem.Do(idem.WithRequest(ctx, request), executor, create)
		if err != nil {
			return err
		}
		if id != 1 || replayed != want {
			return fmt.Errorf("unexpected id=%d replayed=%t", id, replayed)
		}
		fmt.Printf("order=%d replayed=%t\n", id, replayed)
	}
	return nil
}
