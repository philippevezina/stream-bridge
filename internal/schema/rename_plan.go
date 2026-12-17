package schema

import "fmt"

// PlanRenameResume decides where to start applying the pairs of a RENAME TABLE in
// ClickHouse, given which of the involved tables exist there now.
//
// The pairs are applied one by one, so a failure or a restart can leave the rename
// partly done, and the whole statement is then retried or replayed from the binlog.
// PlanRenameResume returns k, the number of leading pairs already applied: the
// caller runs pairs[k:]. k is the smallest value for which both hold:
//   - undoing pairs[k-1] .. pairs[0] from the current state is possible (each
//     destination exists and its source does not), and
//   - applying pairs[k:] from the current state is possible (each source exists
//     and its destination does not).
//
// Preferring the smallest k means a rename that has not started is always applied
// in full. When no k fits, ClickHouse is in a state the rename cannot explain, and
// an error is returned rather than guessing: renaming the wrong table could send
// live data into a table pt-online-schema-change is about to drop.
//
// Table names are compared as-is; all pairs live in the one ClickHouse database.
func PlanRenameResume(pairs []RenamePair, existing map[string]bool) (int, error) {
	for k := 0; k <= len(pairs); k++ {
		if canUndoRenames(pairs[:k], existing) && canApplyRenames(pairs[k:], existing) {
			return k, nil
		}
	}
	return 0, fmt.Errorf("RENAME TABLE cannot be applied or resumed: the tables present in ClickHouse (%v) match neither the state before the rename nor any partial state after it", presentTables(pairs, existing))
}

func canApplyRenames(pairs []RenamePair, existing map[string]bool) bool {
	sim := copyExisting(existing)
	for _, pair := range pairs {
		if !sim[pair.FromTable] || sim[pair.ToTable] {
			return false
		}
		delete(sim, pair.FromTable)
		sim[pair.ToTable] = true
	}
	return true
}

func canUndoRenames(pairs []RenamePair, existing map[string]bool) bool {
	sim := copyExisting(existing)
	for i := len(pairs) - 1; i >= 0; i-- {
		pair := pairs[i]
		if !sim[pair.ToTable] || sim[pair.FromTable] {
			return false
		}
		delete(sim, pair.ToTable)
		sim[pair.FromTable] = true
	}
	return true
}

func copyExisting(existing map[string]bool) map[string]bool {
	sim := make(map[string]bool, len(existing))
	for name, ok := range existing {
		if ok {
			sim[name] = true
		}
	}
	return sim
}

func presentTables(pairs []RenamePair, existing map[string]bool) []string {
	seen := make(map[string]bool)
	var present []string
	for _, pair := range pairs {
		for _, name := range []string{pair.FromTable, pair.ToTable} {
			if !seen[name] && existing[name] {
				present = append(present, name)
			}
			seen[name] = true
		}
	}
	return present
}
