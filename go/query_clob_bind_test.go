package oracle

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	go_ora "github.com/sijms/go-ora/v2"
)

// A query's bound string past the varchar limit goes in as a Clob, and only
// that one; narrow and non-string binds are left as they were (nil shape).
func TestQueryBindShape(t *testing.T) {
	c, _, _ := newStubConnection(t)
	defer closeStubConnection(t, c)
	s := &statementImpl{cnxn: c}
	ctx := context.Background()
	if sh := s.queryBindShape(ctx, nil); sh != nil {
		t.Fatal(sh)
	}
	args := []interface{}{"narrow", int64(1)}
	if sh := s.queryBindShape(ctx, args); sh != nil || args[0] != "narrow" {
		t.Fatal(sh, args)
	}
	wide := strings.Repeat("x", maxInlineStringBytes+1)
	args = []interface{}{"narrow", wide, int64(3)}
	sh := s.queryBindShape(ctx, args)
	if len(sh) != 3 || sh[0] || !sh[1] || sh[2] {
		t.Fatal(sh)
	}
	if cl, ok := args[1].(go_ora.Clob); !ok || cl.String != wide || !cl.Valid {
		t.Fatalf("%T", args[1])
	}
	if args[0] != "narrow" {
		t.Fatal(args[0])
	}
}

// A JSON key set far past 4000 bytes, bound to JSON_TABLE in a query, twice on
// one statement and then narrow again (the bind's shape flips both ways).
func TestIntegrationQueryClobBind(t *testing.T) {
	cnxn, _ := openTestConnection(t)
	ctx := context.Background()
	st, err := cnxn.NewStatement()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.SetSqlQuery(`SELECT COUNT(*), SUM(k.K1) FROM JSON_TABLE(:1, '$[*]' COLUMNS (K1 NUMBER PATH '$')) k`); err != nil {
		t.Fatal(err)
	}
	run := func(n int) {
		keys := make([]string, n)
		want := 0
		for i := range keys {
			keys[i] = strconv.Itoa(1000000 + i)
			want += 1000000 + i
		}
		b := array.NewStringBuilder(memory.DefaultAllocator)
		b.Append("[" + strings.Join(keys, ",") + "]")
		col := b.NewArray()
		rec := array.NewRecordBatch(arrow.NewSchema([]arrow.Field{{Name: "p1", Type: arrow.BinaryTypes.String}}, nil), []arrow.Array{col}, 1)
		col.Release()
		if err := st.Bind(ctx, rec); err != nil {
			t.Fatal(err)
		}
		rec.Release()
		rdr, _, err := st.ExecuteQuery(ctx)
		if err != nil {
			t.Fatalf("%d keys: %v", n, err)
		}
		defer rdr.Release()
		if !rdr.Next() {
			t.Fatalf("%d keys: no row (%v)", n, rdr.Err())
		}
		r := rdr.RecordBatch()
		if got := r.Column(0).ValueStr(0); got != strconv.Itoa(n) {
			t.Fatalf("%d keys: count %s", n, got)
		}
		if got := r.Column(1).ValueStr(0); got != strconv.Itoa(want) {
			t.Fatalf("%d keys: sum %s, want %d", n, got, want)
		}
	}
	run(50000) // ~400 KB
	run(10)
	run(20000)
	if err := st.Prepare(ctx); err != nil {
		t.Fatal(err)
	}
	run(10)
	run(50000)
	run(10)
}
