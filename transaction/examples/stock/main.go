// Compare a rolled-back reservation with a committed one.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"time"

	_ "github.com/go-sql-driver/mysql"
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
	db, err := sql.Open("mysql", "demo:demo@tcp(127.0.0.1:18306)/demo?timeout=3s")
	if err != nil {
		return err
	}
	defer db.Close()
	// The temporary table belongs to one connection and vanishes on close.
	db.SetMaxOpenConns(1)
	if _, err = db.ExecContext(ctx, "CREATE TEMPORARY TABLE stock (quantity INT) ENGINE=InnoDB"); err != nil {
		return err
	}
	if _, err = db.ExecContext(ctx, "INSERT INTO stock VALUES (10)"); err != nil {
		return err
	}
	tx, err := sqltx.New(db, transaction.MySQL)
	if err != nil {
		return err
	}

	rejected := errors.New("order rejected")
	commits := 0
	reserve := func(accept bool) error {
		return tx.ExecTx(ctx, func(ctx context.Context) error {
			if _, err := tx.ExecContext(ctx, "UPDATE stock SET quantity=quantity-3"); err != nil {
				return err
			}
			if err := transaction.AfterCommit(ctx, func() { commits++ }); err != nil {
				return err
			}
			if !accept {
				return rejected
			}
			return nil
		})
	}
	for _, accept := range []bool{false, true} {
		err := reserve(accept)
		if (!accept && !errors.Is(err, rejected)) || (accept && err != nil) {
			return fmt.Errorf("unexpected reservation result: %v", err)
		}
		var remaining int
		if err := db.QueryRowContext(ctx, "SELECT quantity FROM stock").Scan(&remaining); err != nil {
			return err
		}
		fmt.Printf("accepted=%t remaining=%d after_commit=%d\n", accept, remaining, commits)
		if (!accept && (remaining != 10 || commits != 0)) || (accept && (remaining != 7 || commits != 1)) {
			return errors.New("unexpected transaction state")
		}
	}
	return nil
}
