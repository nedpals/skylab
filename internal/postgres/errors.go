package postgres

import (
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"syscall"

	"github.com/jackc/pgx/v5/pgconn"
)

func IsTransientError(err error) bool {
	if errors.Is(err, driver.ErrBadConn) {
		return true
	}

	// handle generic pgerr sir
	if pgErr, isPgErr := errors.AsType[*pgconn.PgError](err); isPgErr {
		switch pgErr.Code {
		case "40001", "40P01", "57P01", "57P03":
			return true
		default:
			// if there's 08 in error code, its a connection-related error
			// https://www.postgresql.org/docs/current/errcodes-appendix.html
			return strings.HasPrefix(pgErr.Code, "08")
		}
	}

	// the rest classifies here
	return errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		pgconn.Timeout(err)
}
