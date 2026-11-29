package syncer

import (
	"database/sql"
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

func TestChargeOwnersLikeRebecca(t *testing.T) {
	valid := func(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }
	add := map[int64]int64{1: 100, 2: 50, 3: 70, 4: 999}
	owners := map[int64]usageOwner{
		1: {admin: valid(10)},                    // admin, no service
		2: {admin: valid(10), service: valid(5)}, // service coefficient 2 for this admin
		3: {service: valid(5)},                   // service only
		// 4: not active/on_hold -> not in owners, charged to nobody
	}
	admins, services, pairs := chargeOwners(add, owners, map[[2]int64]float64{{10, 5}: 2})
	if admins[10] != 200 || len(admins) != 1 {
		t.Fatalf("admins %v", admins)
	}
	if services[5] != 120 || pairs[[2]int64{10, 5}] != 100 {
		t.Fatalf("services %v pairs %v", services, pairs)
	}
	if scaleUsage(10, 0) != 10 || scaleUsage(10, 1.25) != 13 {
		t.Fatalf("scale %d %d", scaleUsage(10, 0), scaleUsage(10, 1.25))
	}
}
