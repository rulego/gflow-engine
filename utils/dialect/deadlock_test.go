package dialect

import (
	"errors"
	"fmt"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestIsDeadlockAndLockTimeout(t *testing.T) {
	if !IsDeadlock(&mysql.MySQLError{Number: 1213}) {
		t.Fatal("mysql 1213 should be deadlock")
	}
	if !IsDeadlock(fmt.Errorf("wrapped: %w", &mysql.MySQLError{Number: 1213})) {
		t.Fatal("wrapped mysql 1213 should be deadlock")
	}
	if !IsDeadlock(&pgconn.PgError{Code: "40P01"}) {
		t.Fatal("pg 40P01 should be deadlock")
	}
	if IsDeadlock(&mysql.MySQLError{Number: 1062}) {
		t.Fatal("duplicate key is not deadlock")
	}
	if IsDeadlock(errors.New("some other error")) {
		t.Fatal("unrelated error is not deadlock")
	}
	if !IsDeadlock(errors.New("Deadlock found when trying to get lock; try restarting transaction")) {
		t.Fatal("mysql text marker should be deadlock")
	}

	if !IsLockTimeout(&mysql.MySQLError{Number: 1205}) {
		t.Fatal("mysql 1205 should be lock timeout")
	}
	if !IsLockTimeout(&pgconn.PgError{Code: "55P03"}) {
		t.Fatal("pg 55P03 should be lock timeout")
	}
	if IsLockTimeout(&mysql.MySQLError{Number: 1062}) {
		t.Fatal("duplicate key is not lock timeout")
	}
}
