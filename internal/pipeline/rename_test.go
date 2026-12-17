package pipeline

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"go.uber.org/zap"

	"github.com/philippevezina/stream-bridge/internal/clickhouse"
	"github.com/philippevezina/stream-bridge/internal/schema"
)

// fakeReplicatedDB behaves like a ClickHouse Replicated database for RENAME TABLE:
// it refuses to rename more than one table per statement.
type fakeReplicatedDB struct {
	tables   map[string]bool
	executed []string
	failAt   int // 1-based index of the ExecuteDDL call to fail; 0 = never
	calls    int
}

var singleRename = regexp.MustCompile("^RENAME TABLE `ch_db`\\.`([^`]+)` TO `ch_db`\\.`([^`]+)`$")

func (f *fakeReplicatedDB) TableExists(_ context.Context, _ string, table string) (bool, error) {
	return f.tables[table], nil
}

func (f *fakeReplicatedDB) ExecuteDDL(_ context.Context, stmt string) error {
	f.calls++
	if f.failAt == f.calls {
		return errors.New("connection reset by peer")
	}
	if strings.Contains(stmt, ",") {
		return errors.New("Database is Replicated, it does not support renaming of multiple tables")
	}
	m := singleRename.FindStringSubmatch(stmt)
	if m == nil {
		return fmt.Errorf("unexpected statement: %s", stmt)
	}
	from, to := m[1], m[2]
	if !f.tables[from] {
		return fmt.Errorf("table %s doesn't exist", from)
	}
	if f.tables[to] {
		return fmt.Errorf("table %s already exists", to)
	}
	delete(f.tables, from)
	f.tables[to] = true
	f.executed = append(f.executed, stmt)
	return nil
}

func translateRename(t *testing.T, pairs []schema.RenamePair) *schema.ClickHouseDDL {
	t.Helper()
	logger := zap.NewNop()
	translator := schema.NewTranslator(logger, &schema.TranslationOptions{CustomTypeMappings: map[string]string{}})
	chDDL, err := schema.NewDDLTranslator(translator, logger).Translate(
		&schema.DDLStatement{Type: schema.DDLTypeRenameTable, RenamePairs: pairs}, clickhouse.EngineReplacingMergeTree, "ch_db")
	if err != nil {
		t.Fatalf("translate: %v", err)
	}
	return chDDL
}

var ptoscPairs = []schema.RenamePair{
	{FromDatabase: "mydb", FromTable: "orders", ToDatabase: "mydb", ToTable: "_orders_old"},
	{FromDatabase: "mydb", FromTable: "_orders_new", ToDatabase: "mydb", ToTable: "orders"},
}

func TestApplyRenameTable_PtOscSwapOnReplicatedDB(t *testing.T) {
	db := &fakeReplicatedDB{tables: map[string]bool{"orders": true, "_orders_new": true}}

	start, err := applyRenameTable(context.Background(), db, translateRename(t, ptoscPairs), ptoscPairs, zap.NewNop())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if start != 0 {
		t.Errorf("start = %d, want 0", start)
	}

	want := []string{
		"RENAME TABLE `ch_db`.`orders` TO `ch_db`.`_orders_old`",
		"RENAME TABLE `ch_db`.`_orders_new` TO `ch_db`.`orders`",
	}
	if strings.Join(db.executed, "\n") != strings.Join(want, "\n") {
		t.Errorf("executed:\n%s\nwant:\n%s", strings.Join(db.executed, "\n"), strings.Join(want, "\n"))
	}
	if !db.tables["orders"] || !db.tables["_orders_old"] || db.tables["_orders_new"] {
		t.Errorf("unexpected final tables: %v", db.tables)
	}
}

// The second step fails; the retry must skip the first step instead of failing
// on it forever (orders is gone, _orders_old exists).
func TestApplyRenameTable_ResumesAfterPartialFailure(t *testing.T) {
	db := &fakeReplicatedDB{tables: map[string]bool{"orders": true, "_orders_new": true}, failAt: 2}
	chDDL := translateRename(t, ptoscPairs)

	if _, err := applyRenameTable(context.Background(), db, chDDL, ptoscPairs, zap.NewNop()); err == nil {
		t.Fatal("expected first attempt to fail")
	}
	if db.tables["orders"] || !db.tables["_orders_old"] {
		t.Fatalf("expected first step applied, tables: %v", db.tables)
	}

	start, err := applyRenameTable(context.Background(), db, chDDL, ptoscPairs, zap.NewNop())
	if err != nil {
		t.Fatalf("retry failed: %v", err)
	}
	if start != 1 {
		t.Errorf("retry start = %d, want 1", start)
	}
	if !db.tables["orders"] || !db.tables["_orders_old"] || db.tables["_orders_new"] {
		t.Errorf("unexpected final tables: %v", db.tables)
	}
}

func TestApplyRenameTable_ReplayAfterSuccessIsNoOp(t *testing.T) {
	db := &fakeReplicatedDB{tables: map[string]bool{"orders": true, "_orders_old": true}}

	start, err := applyRenameTable(context.Background(), db, translateRename(t, ptoscPairs), ptoscPairs, zap.NewNop())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if start != len(ptoscPairs) || len(db.executed) != 0 {
		t.Errorf("expected nothing executed, start=%d executed=%v", start, db.executed)
	}
}

func TestApplyRenameTable_TablesNotReplicated(t *testing.T) {
	db := &fakeReplicatedDB{tables: map[string]bool{"unrelated": true}}

	if _, err := applyRenameTable(context.Background(), db, translateRename(t, ptoscPairs), ptoscPairs, zap.NewNop()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(db.executed) != 0 {
		t.Errorf("expected nothing executed, got %v", db.executed)
	}
}

func TestApplyRenameTable_InconsistentStateChangesNothing(t *testing.T) {
	// _orders_old was already dropped after an earlier, completed swap.
	db := &fakeReplicatedDB{tables: map[string]bool{"orders": true}}

	if _, err := applyRenameTable(context.Background(), db, translateRename(t, ptoscPairs), ptoscPairs, zap.NewNop()); err == nil {
		t.Fatal("expected an error")
	}
	if len(db.executed) != 0 || !db.tables["orders"] {
		t.Errorf("live table must not move: executed=%v tables=%v", db.executed, db.tables)
	}
}
