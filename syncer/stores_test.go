package syncer

import (
	"errors"
	"testing"
)

func TestLockConflict(t *testing.T) {
	for msg, want := range map[string]bool{
		"Error 1213 (40001): Deadlock found when trying to get lock; try restarting transaction": true,
		"Error 1205 (HY000): Lock wait timeout exceeded; try restarting transaction":             true,
		"Error 1146 (42S02): Table 'rebecca.users' doesn't exist":                                false,
	} {
		if got := lockConflict(errors.New(msg)); got != want {
			t.Errorf("%q: got %v", msg, got)
		}
	}
}
