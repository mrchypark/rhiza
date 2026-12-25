package types

import (
	"encoding/base64"
	"encoding/json"
	"strings"
)

const (
	sqlItemTag           = 0x11
	commandSQLArgs       = 999
	commandSQLStatements = 64
)

func EncodeSQLBatch(commands []SQLCommand) ([]byte, error) {
	return encodeCommandBatch(sqlBatchMagic, commands, EncodeSQLBatchItem)
}
func AssembleSQLBatch(items [][]byte) []byte { return assembleCommandBatch(sqlBatchMagic, items) }
func SQLBatchEncodedSize(items [][]byte) int { return BatchEncodedSize(len(sqlBatchMagic), items) }
func DecodeSQLBatch(value []byte) ([]SQLCommand, bool, error) {
	return decodeCommandBatch(sqlBatchMagic, value, readSQLItem)
}

func (w *commandWriter) sqlArgs(args []any) {
	if !w.count(len(args), commandSQLArgs) {
		return
	}
	for _, v := range args {
		// Normalize the SQL API's tagged blob to the same intent as []byte.
		if m, ok := v.(map[string]any); ok && len(m) == 1 {
			if encoded, tagged := m["$rhiza_blob"]; tagged {
				s, ok := encoded.(string)
				if !ok {
					w.err = errCommandWire
					return
				}
				blob, err := base64.StdEncoding.DecodeString(s)
				if err != nil {
					w.err = errCommandWire
					return
				}
				v = blob
			}
		}
		// SQL binds integer lexemes as INTEGER. Keep a decimal point on
		// integral REALs, including -0, without changing Graph or json.Number.
		if real, ok := v.(float64); ok {
			s := commandFloat(real, 64)
			if !strings.ContainsAny(s, ".e") {
				s += ".0"
			}
			v = json.Number(s)
		}
		w.value(v, 0)
		if w.err != nil {
			return
		}
	}
}

func (w *commandWriter) optionalInt(v *int64) {
	w.flag(v != nil)
	if v != nil {
		w.integer(*v)
	}
}

func EncodeSQLBatchItem(c SQLCommand) ([]byte, error) {
	encoded, _, err := encodeSQLBatchItem(c)
	return encoded, err
}

// EncodeSQLBatchItemWithFingerprint encodes c once and returns both the
// batch item wire bytes and its SHA-256 request fingerprint.
func EncodeSQLBatchItemWithFingerprint(c SQLCommand) ([]byte, [32]byte, error) {
	encoded, bodyOffset, err := encodeSQLBatchItem(c)
	if err != nil {
		return nil, [32]byte{}, err
	}
	return encoded, fingerprintSQLBody(encoded[bodyOffset:]), nil
}

func encodeSQLBatchItem(c SQLCommand) ([]byte, int, error) {
	var w commandWriter
	w.byte(sqlItemTag)
	w.text(c.RequestID)
	bodyOffset := len(w.data)
	w.text(c.SQL)
	w.sqlArgs(c.Args)
	w.flag(c.WantRows)
	w.flag(c.RequireOne)
	if !w.count(len(c.Statements), commandSQLStatements) {
		return nil, 0, w.err
	}
	for _, s := range c.Statements {
		w.text(s.SQL)
		w.sqlArgs(s.Args)
		w.flag(s.WantRows)
		w.optionalInt(s.ExpectedRowsAffected)
		w.optionalInt(s.ExpectedReturnedRows)
		if !w.count(len(s.OutputRefs), commandSQLArgs) {
			return nil, 0, w.err
		}
		for _, ref := range s.OutputRefs {
			w.integer(int64(ref.ArgIndex))
			w.integer(int64(ref.StatementIndex))
			w.text(ref.ColumnName)
			w.flag(ref.ColumnIndex != nil)
			if ref.ColumnIndex != nil {
				w.integer(int64(*ref.ColumnIndex))
			}
		}
	}
	w.flag(c.Migration != nil)
	if m := c.Migration; m != nil {
		w.integer(m.Version)
		w.text(m.Name)
		w.text(m.Checksum)
	}
	if w.err != nil {
		return nil, 0, w.err
	}
	return w.data, bodyOffset, nil
}

func (r *commandReader) sqlArgs() []any {
	n := r.valueCount(commandSQLArgs, 1)
	if n == 0 {
		return nil
	}
	args := make([]any, n)
	for i := range args {
		args[i] = r.value(0)
		if m, ok := args[i].(map[string]any); ok && len(m) == 1 {
			if _, tagged := m["$rhiza_blob"]; tagged {
				r.err = errCommandWire
			}
		}
		if r.err != nil {
			return nil
		}
	}
	return args
}

func (r *commandReader) optionalInt() *int64 {
	if !r.flag() {
		return nil
	}
	v := r.integer()
	return &v
}

func readSQLItem(r *commandReader) SQLCommand {
	r.nodes = 0
	if r.byte() != sqlItemTag {
		r.err = errCommandWire
		return SQLCommand{}
	}
	c := SQLCommand{RequestID: r.text(), SQL: r.text(), Args: r.sqlArgs(), WantRows: r.flag(), RequireOne: r.flag()}
	if n := r.count(commandSQLStatements, 6); n != 0 {
		c.Statements = make([]SQLStatement, n)
	}
	for i := range c.Statements {
		s := &c.Statements[i]
		s.SQL = r.text()
		s.Args = r.sqlArgs()
		s.WantRows = r.flag()
		s.ExpectedRowsAffected = r.optionalInt()
		s.ExpectedReturnedRows = r.optionalInt()
		if n := r.count(commandSQLArgs, 4); n != 0 {
			s.OutputRefs = make([]SQLStatementOutputRef, n)
		}
		for j := range s.OutputRefs {
			ref := &s.OutputRefs[j]
			ref.ArgIndex = r.index()
			ref.StatementIndex = r.index()
			ref.ColumnName = r.text()
			if r.flag() {
				v := r.index()
				ref.ColumnIndex = &v
			}
		}
		if r.err != nil {
			return SQLCommand{}
		}
	}
	if r.flag() {
		c.Migration = &SQLMigration{Version: r.integer(), Name: r.text(), Checksum: r.text()}
	}
	return c
}
