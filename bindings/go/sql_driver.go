package bucklite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"strings"
)

func stringsNewReader(s string) *strings.Reader {
	return strings.NewReader(s)
}

// Connector returns a database/sql/driver.Connector backed by this VaultDB.
func (d *VaultDB) Connector() driver.Connector {
	return &vaultConnector{db: d}
}

// SQLDB returns a standard *sql.DB handle backed by this VaultDB.
func (d *VaultDB) SQLDB() *sql.DB {
	return sql.OpenDB(d.Connector())
}

type vaultConnector struct {
	db *VaultDB
}

func (c *vaultConnector) Connect(_ context.Context) (driver.Conn, error) {
	return &vaultConn{db: c.db}, nil
}

func (c *vaultConnector) Driver() driver.Driver {
	return vaultDriver{}
}

type vaultDriver struct{}

func (vaultDriver) Open(string) (driver.Conn, error) {
	return nil, &Error{Code: ErrInvalidInput, Message: "use vault.DB.SQLDB() or vault.DB.Connector()"}
}

type vaultConn struct {
	db *VaultDB
}

func (c *vaultConn) Prepare(query string) (driver.Stmt, error) {
	return &vaultStmt{db: c.db, query: query}, nil
}

func (c *vaultConn) Close() error { return nil }

func (c *vaultConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *vaultConn) BeginTx(ctx context.Context, _ driver.TxOptions) (driver.Tx, error) {
	if _, err := c.db.Execute(ctx, "BEGIN IMMEDIATE"); err != nil {
		return nil, err
	}
	return &vaultTx{db: c.db}, nil
}

func namedValuesToAny(args []driver.NamedValue) []any {
	out := make([]any, len(args))
	for i, a := range args {
		out[i] = a.Value
	}
	return out
}

func valuesToAny(args []driver.Value) []any {
	out := make([]any, len(args))
	for i, a := range args {
		out[i] = a
	}
	return out
}

func (c *vaultConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	res, err := c.db.Execute(ctx, query, namedValuesToAny(args)...)
	if err != nil {
		return nil, err
	}
	return vaultResult{rowsAffected: int64(res.RowsAffected), lastInsertID: res.LastInsertRowID}, nil
}

func (c *vaultConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	tbl, err := c.db.QueryTable(ctx, query, namedValuesToAny(args)...)
	if err != nil {
		return nil, err
	}
	return &vaultRows{table: tbl}, nil
}

type vaultStmt struct {
	db    *VaultDB
	query string
}

func (s *vaultStmt) Close() error  { return nil }
func (s *vaultStmt) NumInput() int { return -1 }

func (s *vaultStmt) Exec(args []driver.Value) (driver.Result, error) {
	res, err := s.db.Execute(context.Background(), s.query, valuesToAny(args)...)
	if err != nil {
		return nil, err
	}
	return vaultResult{rowsAffected: int64(res.RowsAffected), lastInsertID: res.LastInsertRowID}, nil
}

func (s *vaultStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	res, err := s.db.Execute(ctx, s.query, namedValuesToAny(args)...)
	if err != nil {
		return nil, err
	}
	return vaultResult{rowsAffected: int64(res.RowsAffected), lastInsertID: res.LastInsertRowID}, nil
}

func (s *vaultStmt) Query(args []driver.Value) (driver.Rows, error) {
	tbl, err := s.db.QueryTable(context.Background(), s.query, valuesToAny(args)...)
	if err != nil {
		return nil, err
	}
	return &vaultRows{table: tbl}, nil
}

func (s *vaultStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	tbl, err := s.db.QueryTable(ctx, s.query, namedValuesToAny(args)...)
	if err != nil {
		return nil, err
	}
	return &vaultRows{table: tbl}, nil
}

type vaultTx struct {
	db *VaultDB
}

func (t *vaultTx) Commit() error {
	_, err := t.db.Execute(context.Background(), "COMMIT")
	return err
}

func (t *vaultTx) Rollback() error {
	_, err := t.db.Execute(context.Background(), "ROLLBACK")
	return err
}

type vaultResult struct {
	rowsAffected int64
	lastInsertID int64
}

func (r vaultResult) LastInsertId() (int64, error) { return r.lastInsertID, nil }
func (r vaultResult) RowsAffected() (int64, error) { return r.rowsAffected, nil }

type vaultRows struct {
	table *QueryTable
	idx   int
}

func (r *vaultRows) Columns() []string { return r.table.Columns }
func (r *vaultRows) Close() error      { return nil }

func (r *vaultRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.table.Rows) {
		return io.EOF
	}
	row := r.table.Rows[r.idx]
	r.idx++
	for i := range dest {
		if i < len(row) {
			dest[i] = row[i]
		} else {
			dest[i] = nil
		}
	}
	return nil
}
