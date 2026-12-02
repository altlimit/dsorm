package local

import (
	"context"
	"sync"
	"testing"

	"cloud.google.com/go/datastore"
	"github.com/altlimit/dsorm/ds"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	s := NewStore(t.TempDir())
	t.Cleanup(func() { s.Close() })
	return s
}

func countRows(t *testing.T, s *Store, kind string) int {
	t.Helper()
	db, err := s.DB("")
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM "` + kind + `"`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func entity(n int64) datastore.PropertyList {
	return datastore.PropertyList{{Name: "n", Value: n}}
}

// forceIDs makes generateID return ids in order, then fall back to nextID.
func forceIDs(t *testing.T, ids ...int64) {
	t.Helper()
	var mu sync.Mutex
	generateID = func() int64 {
		mu.Lock()
		defer mu.Unlock()
		if len(ids) == 0 {
			return nextID()
		}
		id := ids[0]
		ids = ids[1:]
		return id
	}
	t.Cleanup(func() { generateID = nextID })
}

func TestGenerateIDUnique(t *testing.T) {
	const goroutines, perG = 8, 5000
	ids := make(chan int64, goroutines*perG)
	var wg sync.WaitGroup
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range perG {
				ids <- generateID()
			}
		}()
	}
	wg.Wait()
	close(ids)
	seen := make(map[int64]bool, goroutines*perG)
	for id := range ids {
		if seen[id] {
			t.Fatalf("duplicate ID %d", id)
		}
		if id <= 0 || id >= 1<<53 {
			t.Fatalf("ID %d outside (0, 2^53)", id)
		}
		seen[id] = true
	}
}

// Regression: allocated IDs used to collide ~1 in 1024 per pair within a
// millisecond, and the collision silently replaced the earlier entity.
func TestPutMultiIncompleteKeysAllStored(t *testing.T) {
	s := newTestStore(t)
	const n = 500
	keys := make([]*datastore.Key, n)
	src := make([]datastore.PropertyList, n)
	for i := range keys {
		keys[i] = datastore.IncompleteKey("Item", nil)
		src[i] = entity(int64(i))
	}
	got, err := s.PutMulti(context.Background(), keys, src)
	if err != nil {
		t.Fatal(err)
	}
	seen := make(map[int64]bool)
	for _, k := range got {
		seen[k.ID] = true
	}
	if len(seen) != n {
		t.Fatalf("got %d distinct IDs, want %d", len(seen), n)
	}
	if rows := countRows(t, s, "Item"); rows != n {
		t.Fatalf("stored %d rows, want %d", rows, n)
	}
}

func TestTransactionIncompleteKeysAllStored(t *testing.T) {
	s := newTestStore(t)
	const n = 500
	_, err := s.RunInTransaction(context.Background(), func(tx ds.TransactionStore) error {
		keys := make([]*datastore.Key, n)
		src := make([]datastore.PropertyList, n)
		for i := range keys {
			keys[i] = datastore.IncompleteKey("Item", nil)
			src[i] = entity(int64(i))
		}
		_, err := tx.PutMulti(keys, src)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if rows := countRows(t, s, "Item"); rows != n {
		t.Fatalf("stored %d rows, want %d", rows, n)
	}
}

// An allocated ID that already has a row (picked by another process sharing
// the directory) is replaced with a fresh one, not written over the row.
func TestPutMultiReallocatesTakenID(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	const taken = int64(4503599627370497)
	if _, err := s.Put(ctx, datastore.IDKey("Item", taken, nil), &datastore.PropertyList{{Name: "n", Value: int64(1)}}); err != nil {
		t.Fatal(err)
	}

	forceIDs(t, taken)
	k, err := s.Put(ctx, datastore.IncompleteKey("Item", nil), &datastore.PropertyList{{Name: "n", Value: int64(2)}})
	if err != nil {
		t.Fatal(err)
	}
	if k.ID == taken {
		t.Fatalf("new entity got the taken ID %d", taken)
	}

	var orig datastore.PropertyList
	if err := s.Get(ctx, datastore.IDKey("Item", taken, nil), &orig); err != nil {
		t.Fatal(err)
	}
	if len(orig) != 1 || orig[0].Value != int64(1) {
		t.Fatalf("existing entity was overwritten: %v", orig)
	}
	if rows := countRows(t, s, "Item"); rows != 2 {
		t.Fatalf("stored %d rows, want 2", rows)
	}
}

// In a transaction the ID is already visible to the caller, so a taken ID
// fails the commit as contention; RunInTransaction retries with a fresh ID.
func TestTransactionTakenIDRetries(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	const taken = int64(4503599627370497)
	if _, err := s.Put(ctx, datastore.IDKey("Item", taken, nil), &datastore.PropertyList{{Name: "n", Value: int64(1)}}); err != nil {
		t.Fatal(err)
	}

	forceIDs(t, taken)
	attempts := 0
	var lastKey *datastore.Key
	_, err := s.RunInTransaction(ctx, func(tx ds.TransactionStore) error {
		attempts++
		lastKey = datastore.IncompleteKey("Item", nil)
		_, err := tx.Put(lastKey, &datastore.PropertyList{{Name: "n", Value: int64(2)}})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if attempts != 2 {
		t.Fatalf("ran %d attempts, want 2", attempts)
	}
	if lastKey.ID == taken {
		t.Fatalf("new entity got the taken ID %d", taken)
	}

	var orig datastore.PropertyList
	if err := s.Get(ctx, datastore.IDKey("Item", taken, nil), &orig); err != nil {
		t.Fatal(err)
	}
	if len(orig) != 1 || orig[0].Value != int64(1) {
		t.Fatalf("existing entity was overwritten: %v", orig)
	}
	if rows := countRows(t, s, "Item"); rows != 2 {
		t.Fatalf("stored %d rows, want 2", rows)
	}

	// A manual transaction surfaces the contention to the caller.
	forceIDs(t, taken)
	tx, err := s.NewTransaction(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Put(datastore.IncompleteKey("Item", nil), &datastore.PropertyList{{Name: "n", Value: int64(3)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Commit(); err != datastore.ErrConcurrentTransaction {
		t.Fatalf("Commit err = %v, want ErrConcurrentTransaction", err)
	}
	if rows := countRows(t, s, "Item"); rows != 2 {
		t.Fatalf("stored %d rows after failed commit, want 2", rows)
	}
}
