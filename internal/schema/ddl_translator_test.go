package schema

import (
	"strings"
	"testing"

	"go.uber.org/zap"

	"github.com/philippevezina/stream-bridge/internal/clickhouse"
)

func TestDDLTranslator_CreateTable_UsesConfiguredEngine(t *testing.T) {
	tests := []struct {
		name            string
		engine          clickhouse.TableEngine
		zooPath         string
		replicaName     string
		expectedContain string
	}{
		{
			name:            "ReplacingMergeTree",
			engine:          clickhouse.EngineReplacingMergeTree,
			expectedContain: "ENGINE = ReplacingMergeTree(_version, _is_deleted)",
		},
		{
			name:            "ReplicatedReplacingMergeTree without zoo_path",
			engine:          clickhouse.EngineReplicatedReplacingMergeTree,
			expectedContain: "ENGINE = ReplicatedReplacingMergeTree(_version, _is_deleted)",
		},
		{
			name:            "ReplicatedReplacingMergeTree with zoo_path",
			engine:          clickhouse.EngineReplicatedReplacingMergeTree,
			zooPath:         "/clickhouse/tables/{shard}/{database}/{table}",
			replicaName:     "{replica}",
			expectedContain: "ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}', _version, _is_deleted)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger := zap.NewNop()
			translator := NewTranslator(logger, &TranslationOptions{
				Engine:              tt.engine,
				ZooPath:             tt.zooPath,
				ReplicaName:         tt.replicaName,
				PreserveNullability: true,
				TimestampPrecision:  3,
				DefaultStringLength: 255,
				CustomTypeMappings:  make(map[string]string),
			})

			ddlTranslator := NewDDLTranslator(translator, logger)

			mysqlDDL := &DDLStatement{
				Type:     DDLTypeCreateTable,
				Database: "mydb",
				Table:    "test_table",
				Columns: []DDLColumn{
					{Name: "id", Type: "INT", Nullable: false, Attributes: map[string]string{"primary_key": "true"}},
					{Name: "name", Type: "VARCHAR(255)", Nullable: true, Attributes: map[string]string{}},
				},
			}

			result, err := ddlTranslator.Translate(mysqlDDL, tt.engine, "ch_db")
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if len(result.Statements) != 1 {
				t.Fatalf("expected 1 statement, got %d", len(result.Statements))
			}

			stmt := result.Statements[0]
			if !strings.Contains(stmt, tt.expectedContain) {
				t.Errorf("DDL should contain %q\nGot:\n%s", tt.expectedContain, stmt)
			}
		})
	}
}

func TestDDLTranslator_RenameTable_SinglePair(t *testing.T) {
	logger := zap.NewNop()
	translator := NewTranslator(logger, &TranslationOptions{
		Engine:              clickhouse.EngineReplacingMergeTree,
		PreserveNullability: true,
		TimestampPrecision:  3,
		DefaultStringLength: 255,
		CustomTypeMappings:  make(map[string]string),
	})
	ddlTranslator := NewDDLTranslator(translator, logger)

	mysqlDDL := &DDLStatement{
		Type:     DDLTypeRenameTable,
		Database: "mydb",
		Table:    "old_table",
		RenamePairs: []RenamePair{
			{FromDatabase: "mydb", FromTable: "old_table", ToDatabase: "mydb", ToTable: "new_table"},
		},
	}

	result, err := ddlTranslator.Translate(mysqlDDL, clickhouse.EngineReplacingMergeTree, "ch_db")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if result.Type != DDLTypeRenameTable {
		t.Fatalf("expected RENAME_TABLE type, got %s", result.Type)
	}

	if len(result.Statements) != 1 {
		t.Fatalf("expected 1 statement, got %d", len(result.Statements))
	}

	expected := "RENAME TABLE `ch_db`.`old_table` TO `ch_db`.`new_table`"
	if result.Statements[0] != expected {
		t.Errorf("expected statement:\n%s\ngot:\n%s", expected, result.Statements[0])
	}

	if result.IsDestructive {
		t.Error("RENAME TABLE should not be destructive")
	}
}

func TestDDLTranslator_RenameTable_MultiPair(t *testing.T) {
	logger := zap.NewNop()
	translator := NewTranslator(logger, &TranslationOptions{
		Engine:              clickhouse.EngineReplacingMergeTree,
		PreserveNullability: true,
		TimestampPrecision:  3,
		DefaultStringLength: 255,
		CustomTypeMappings:  make(map[string]string),
	})
	ddlTranslator := NewDDLTranslator(translator, logger)

	mysqlDDL := &DDLStatement{
		Type:     DDLTypeRenameTable,
		Database: "mydb",
		Table:    "integration_invoice_details",
		RenamePairs: []RenamePair{
			{FromDatabase: "mydb", FromTable: "integration_invoice_details", ToDatabase: "mydb", ToTable: "_integration_invoice_details_old"},
			{FromDatabase: "mydb", FromTable: "_integration_invoice_details_new", ToDatabase: "mydb", ToTable: "integration_invoice_details"},
		},
	}

	result, err := ddlTranslator.Translate(mysqlDDL, clickhouse.EngineReplacingMergeTree, "ch_db")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Replicated databases reject multi-pair RENAME TABLE: one statement per pair, in order.
	expected := []string{
		"RENAME TABLE `ch_db`.`integration_invoice_details` TO `ch_db`.`_integration_invoice_details_old`",
		"RENAME TABLE `ch_db`.`_integration_invoice_details_new` TO `ch_db`.`integration_invoice_details`",
	}
	if len(result.Statements) != len(expected) {
		t.Fatalf("expected %d statements, got %d: %v", len(expected), len(result.Statements), result.Statements)
	}
	for i, want := range expected {
		if result.Statements[i] != want {
			t.Errorf("statement %d:\nwant %s\ngot  %s", i, want, result.Statements[i])
		}
		if strings.Contains(result.Statements[i], ",") {
			t.Errorf("statement %d renames more than one table: %s", i, result.Statements[i])
		}
	}
}

func TestDDLTranslator_RenameTable_EmptyPairs(t *testing.T) {
	logger := zap.NewNop()
	translator := NewTranslator(logger, &TranslationOptions{
		Engine:              clickhouse.EngineReplacingMergeTree,
		PreserveNullability: true,
		TimestampPrecision:  3,
		DefaultStringLength: 255,
		CustomTypeMappings:  make(map[string]string),
	})
	ddlTranslator := NewDDLTranslator(translator, logger)

	mysqlDDL := &DDLStatement{
		Type:        DDLTypeRenameTable,
		RenamePairs: []RenamePair{},
	}

	_, err := ddlTranslator.Translate(mysqlDDL, clickhouse.EngineReplacingMergeTree, "ch_db")
	if err == nil {
		t.Fatal("expected error for empty rename pairs")
	}
}

func TestDDLTranslator_RenameColumn(t *testing.T) {
	logger := zap.NewNop()
	translator := NewTranslator(logger, &TranslationOptions{
		Engine:              clickhouse.EngineReplacingMergeTree,
		PreserveNullability: true,
		TimestampPrecision:  3,
		DefaultStringLength: 255,
		CustomTypeMappings:  make(map[string]string),
	})
	ddlTranslator := NewDDLTranslator(translator, logger)

	mysqlDDL := &DDLStatement{
		Type:     DDLTypeAlterTable,
		Database: "mydb",
		Table:    "test_table",
		Operations: []DDLOperation{
			{
				Action:  DDLActionRenameColumn,
				OldName: "old_col",
				NewName: "new_col",
			},
		},
	}

	result, err := ddlTranslator.Translate(mysqlDDL, clickhouse.EngineReplacingMergeTree, "ch_db")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(result.Statements) != 1 {
		t.Fatalf("expected 1 statement, got %d", len(result.Statements))
	}

	expected := "ALTER TABLE `ch_db`.`test_table` RENAME COLUMN `old_col` TO `new_col`"
	if result.Statements[0] != expected {
		t.Errorf("expected statement:\n%s\ngot:\n%s", expected, result.Statements[0])
	}

	if result.IsDestructive {
		t.Error("RENAME COLUMN should not be destructive")
	}
}

func TestDDLTranslator_RenameColumn_MissingNames(t *testing.T) {
	logger := zap.NewNop()
	translator := NewTranslator(logger, &TranslationOptions{
		Engine:              clickhouse.EngineReplacingMergeTree,
		PreserveNullability: true,
		TimestampPrecision:  3,
		DefaultStringLength: 255,
		CustomTypeMappings:  make(map[string]string),
	})
	ddlTranslator := NewDDLTranslator(translator, logger)

	tests := []struct {
		name    string
		oldName string
		newName string
	}{
		{name: "missing old name", oldName: "", newName: "new_col"},
		{name: "missing new name", oldName: "old_col", newName: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mysqlDDL := &DDLStatement{
				Type:     DDLTypeAlterTable,
				Database: "mydb",
				Table:    "test_table",
				Operations: []DDLOperation{
					{
						Action:  DDLActionRenameColumn,
						OldName: tt.oldName,
						NewName: tt.newName,
					},
				},
			}

			_, err := ddlTranslator.Translate(mysqlDDL, clickhouse.EngineReplacingMergeTree, "ch_db")
			if err == nil {
				t.Fatal("expected error for missing column name")
			}
		})
	}
}

// ClickHouse refuses MODIFY COLUMN from Nullable(T) to T without a DEFAULT
// (code 36), so a NOT NULL column with no MySQL default gets the type's zero.
func TestDDLTranslator_ModifyColumn_DefaultClause(t *testing.T) {
	tests := []struct {
		name     string
		action   DDLAction
		oldName  string
		column   DDLColumn
		expected string
	}{
		{
			name:     "NOT NULL without default gets zero default",
			action:   DDLActionModifyColumn,
			column:   DDLColumn{Name: "slug", Type: "VARCHAR(255)", Nullable: false, Attributes: map[string]string{}},
			expected: "ALTER TABLE `mydb`.`t` MODIFY COLUMN `slug` String DEFAULT defaultValueOfTypeName('String')",
		},
		{
			name:     "NOT NULL with MySQL default keeps it",
			action:   DDLActionModifyColumn,
			column:   DDLColumn{Name: "count", Type: "INT", Nullable: false, DefaultValue: "5", Attributes: map[string]string{}},
			expected: "ALTER TABLE `mydb`.`t` MODIFY COLUMN `count` Int32 DEFAULT 5",
		},
		{
			name:     "Nullable column gets no default",
			action:   DDLActionModifyColumn,
			column:   DDLColumn{Name: "slug", Type: "VARCHAR(255)", Nullable: true, Attributes: map[string]string{}},
			expected: "ALTER TABLE `mydb`.`t` MODIFY COLUMN `slug` Nullable(String)",
		},
		{
			name:     "CHANGE COLUMN NOT NULL without default gets zero default",
			action:   DDLActionChangeColumn,
			oldName:  "old_slug",
			column:   DDLColumn{Name: "slug", Type: "VARCHAR(255)", Nullable: false, Attributes: map[string]string{}},
			expected: "ALTER TABLE `mydb`.`t` MODIFY COLUMN `slug` String DEFAULT defaultValueOfTypeName('String')",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger := zap.NewNop()
			translator := NewTranslator(logger, &TranslationOptions{
				Engine:              clickhouse.EngineReplacingMergeTree,
				PreserveNullability: true,
				TimestampPrecision:  3,
				DefaultStringLength: 255,
				CustomTypeMappings:  make(map[string]string),
			})
			ddlTranslator := NewDDLTranslator(translator, logger)

			col := tt.column
			mysqlDDL := &DDLStatement{
				Type:       DDLTypeAlterTable,
				Database:   "mydb",
				Table:      "t",
				Operations: []DDLOperation{{Action: tt.action, Column: &col, OldName: tt.oldName}},
			}

			result, err := ddlTranslator.Translate(mysqlDDL, clickhouse.EngineReplacingMergeTree, "mydb")
			if err != nil {
				t.Fatalf("Translate failed: %v", err)
			}
			last := result.Statements[len(result.Statements)-1]
			if last != tt.expected {
				t.Errorf("got  %q\nwant %q", last, tt.expected)
			}
		})
	}
}

func TestModifyColumnDefaultClause_EscapesType(t *testing.T) {
	got := modifyColumnDefaultClause(&ClickHouseColumn{Type: "DateTime64(3, 'UTC')"})
	want := ` DEFAULT defaultValueOfTypeName('DateTime64(3, \'UTC\')')`
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
