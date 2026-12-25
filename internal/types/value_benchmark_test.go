package types

import (
	"bytes"
	"testing"
)

func BenchmarkSQLBatchCodec(b *testing.B) {
	for _, payload := range []struct {
		name  string
		value any
	}{
		{name: "json", value: "representative embedded SQL value"},
		{name: "blob_1k", value: bytes.Repeat([]byte{0x5a}, 1024)},
	} {
		b.Run(payload.name, func(b *testing.B) {
			command := SQLCommand{
				RequestID: "benchmark-request",
				SQL:       "INSERT INTO records (id, value) VALUES (?, ?)",
				Args:      []any{int64(1), payload.value},
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				encoded, err := EncodeSQLBatchItem(command)
				if err != nil {
					b.Fatal(err)
				}
				decoded, recognized, err := DecodeSQLBatch(AssembleSQLBatch([][]byte{encoded}))
				if err != nil || !recognized || len(decoded) != 1 {
					b.Fatalf("SQL batch codec: recognized=%t commands=%d err=%v", recognized, len(decoded), err)
				}
			}
		})
		b.Run(payload.name+"_encode", func(b *testing.B) {
			command := SQLCommand{RequestID: "benchmark-request", SQL: "INSERT INTO records (id, value) VALUES (?, ?)", Args: []any{int64(1), payload.value}}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := EncodeSQLBatchItem(command); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(payload.name+"_decode", func(b *testing.B) {
			command := SQLCommand{RequestID: "benchmark-request", SQL: "INSERT INTO records (id, value) VALUES (?, ?)", Args: []any{int64(1), payload.value}}
			encoded, err := EncodeSQLBatch([]SQLCommand{command})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				decoded, recognized, err := DecodeSQLBatch(encoded)
				if err != nil || !recognized || len(decoded) != 1 {
					b.Fatalf("SQL batch decode: recognized=%t commands=%d err=%v", recognized, len(decoded), err)
				}
			}
		})
	}
}

func BenchmarkSQLEncodeAndFingerprint(b *testing.B) {
	rowsOne := int64(1)
	colIdx := 0
	cases := []struct {
		name    string
		command SQLCommand
	}{
		{
			name: "json",
			command: SQLCommand{
				RequestID: "benchmark-request",
				SQL:       "INSERT INTO records (id, value) VALUES (?, ?)",
				Args:      []any{int64(1), "representative embedded SQL value"},
			},
		},
		{
			name: "blob_1k",
			command: SQLCommand{
				RequestID: "benchmark-request",
				SQL:       "INSERT INTO records (id, value) VALUES (?, ?)",
				Args:      []any{int64(1), bytes.Repeat([]byte{0x5a}, 1024)},
			},
		},
		{
			name: "statements",
			command: SQLCommand{
				RequestID: "benchmark-tx-request",
				Statements: []SQLStatement{
					{SQL: "INSERT INTO parent(name) VALUES (?) RETURNING id", Args: []any{"alice"}, WantRows: true},
					{
						SQL:                  "INSERT INTO child(parent_id, value) VALUES (?, ?)",
						Args:                 []any{nil, "payload"},
						ExpectedRowsAffected: &rowsOne,
						OutputRefs:           []SQLStatementOutputRef{{ArgIndex: 0, StatementIndex: 0, ColumnIndex: &colIdx}},
					},
				},
			},
		},
	}

	for _, tc := range cases {
		b.Run(tc.name+"/two_pass", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				encoded, err := EncodeSQLBatchItem(tc.command)
				if err != nil {
					b.Fatal(err)
				}
				fp, err := SQLFingerprint(tc.command)
				if err != nil {
					b.Fatal(err)
				}
				if len(encoded) == 0 || fp == [32]byte{} {
					b.Fatal("empty encode or fingerprint")
				}
			}
		})
		b.Run(tc.name+"/single_pass", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				encoded, fp, err := EncodeSQLBatchItemWithFingerprint(tc.command)
				if err != nil {
					b.Fatal(err)
				}
				if len(encoded) == 0 || fp == [32]byte{} {
					b.Fatal("empty encode or fingerprint")
				}
			}
		})
	}
}
