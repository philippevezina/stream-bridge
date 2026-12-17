package schema

import "testing"

func renamePairsOf(names ...string) []RenamePair {
	var out []RenamePair
	for i := 0; i+1 < len(names); i += 2 {
		out = append(out, RenamePair{FromTable: names[i], ToTable: names[i+1]})
	}
	return out
}

func tableSet(names ...string) map[string]bool {
	m := make(map[string]bool)
	for _, n := range names {
		m[n] = true
	}
	return m
}

func TestPlanRenameResume(t *testing.T) {
	ptosc := renamePairsOf("a", "_a_old", "_a_new", "a")
	swap := renamePairsOf("a", "tmp", "b", "a", "tmp", "b")

	tests := []struct {
		name     string
		pairs    []RenamePair
		existing map[string]bool
		want     int
		wantErr  bool
	}{
		{"pt-osc not started", ptosc, tableSet("a", "_a_new"), 0, false},
		{"pt-osc first pair applied", ptosc, tableSet("_a_old", "_a_new"), 1, false},
		{"pt-osc fully applied", ptosc, tableSet("a", "_a_old"), 2, false},
		{"pt-osc with unrelated tables", ptosc, tableSet("a", "_a_new", "other"), 0, false},
		// Replay after pt-osc already dropped _a_old: renaming a would move the
		// live table, so refuse.
		{"pt-osc replay after drop of _a_old", ptosc, tableSet("a"), 0, true},
		{"pt-osc destination already taken", ptosc, tableSet("a", "_a_new", "_a_old"), 0, true},

		// Existence cannot tell a finished swap from one not started; a rename
		// not started is the common case, so it wins.
		{"swap not started", swap, tableSet("a", "b"), 0, false},
		{"swap first pair applied", swap, tableSet("tmp", "b"), 1, false},
		{"swap two pairs applied", swap, tableSet("tmp", "a"), 2, false},

		{"chain not started", renamePairsOf("a", "b", "b", "c"), tableSet("a"), 0, false},
		{"chain first pair applied", renamePairsOf("a", "b", "b", "c"), tableSet("b"), 1, false},
		{"chain fully applied", renamePairsOf("a", "b", "b", "c"), tableSet("c"), 2, false},

		{"single not started", renamePairsOf("x", "y"), tableSet("x"), 0, false},
		{"single applied", renamePairsOf("x", "y"), tableSet("y"), 1, false},
		{"single both exist", renamePairsOf("x", "y"), tableSet("x", "y"), 0, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := PlanRenameResume(tt.pairs, tt.existing)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got start=%d", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("start = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestPlanRenameResume_DoesNotMutateInput(t *testing.T) {
	existing := tableSet("a", "_a_new")
	if _, err := PlanRenameResume(renamePairsOf("a", "_a_old", "_a_new", "a"), existing); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(existing) != 2 || !existing["a"] || !existing["_a_new"] {
		t.Errorf("input map was modified: %v", existing)
	}
}
