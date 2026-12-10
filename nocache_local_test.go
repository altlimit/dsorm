package dsorm_test

import (
	"context"
	"testing"

	"github.com/altlimit/dsorm"
	"github.com/altlimit/dsorm/ds/local"
)

type NoCacheLocalModel struct {
	dsorm.Base
	ID   int64 `model:"id"`
	Name string
}

// With no cache, ds.Client hands Get's []interface{}{&entity} straight to the
// store, and the local store used to reject it as an invalid entity type.
func TestNoCacheLocalStore(t *testing.T) {
	ctx := context.Background()
	db, err := dsorm.New(ctx, dsorm.WithStore(local.NewStore(t.TempDir())), dsorm.WithNoCache())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Put(ctx, &NoCacheLocalModel{ID: 1, Name: "a"}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got := &NoCacheLocalModel{ID: 1}
	if err := db.Get(ctx, got); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Name != "a" {
		t.Errorf("Get Name = %q, want a", got.Name)
	}

	many := []*NoCacheLocalModel{{ID: 1}, {ID: 2}}
	if err := db.GetMulti(ctx, many); err != nil {
		t.Fatalf("GetMulti: %v", err)
	}
	if many[0] == nil || many[0].Name != "a" || many[1] != nil {
		t.Errorf("GetMulti = %v, want [a, nil]", many)
	}

	_, err = db.Transact(ctx, func(tx *dsorm.Transaction) error {
		m := &NoCacheLocalModel{ID: 1}
		if err := tx.Get(m); err != nil {
			return err
		}
		m.Name = "b"
		return tx.Put(m)
	})
	if err != nil {
		t.Fatalf("Transact: %v", err)
	}
	got = &NoCacheLocalModel{ID: 1}
	if err := db.Get(ctx, got); err != nil || got.Name != "b" {
		t.Errorf("Get after transaction = %q, %v; want b", got.Name, err)
	}
}
