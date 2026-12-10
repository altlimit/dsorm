package local

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/datastore"
	"github.com/altlimit/dsorm/ds"
	"google.golang.org/api/iterator"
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

func getN(t *testing.T, s *Store, k *datastore.Key) int64 {
	t.Helper()
	var pl datastore.PropertyList
	if err := s.Get(context.Background(), k, &pl); err != nil {
		t.Fatalf("Get %v: %v", k, err)
	}
	if len(pl) != 1 {
		t.Fatalf("Get %v: props %v", k, pl)
	}
	return pl[0].Value.(int64)
}

func queryKeys(t *testing.T, s *Store, q ds.Query) []*datastore.Key {
	t.Helper()
	it := s.Run(context.Background(), q)
	var keys []*datastore.Key
	for {
		var pl datastore.PropertyList
		k, err := it.Next(&pl)
		if err == iterator.Done {
			return keys
		}
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, k)
	}
}

// Regression: rows were keyed by the bare ID, so children with the same ID
// under different parents (or grandparents) shared one row.
func TestSameIDUnderDifferentParents(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	g1 := datastore.NameKey("Org", "g1", nil)
	g2 := datastore.NameKey("Org", "g2", nil)
	p1 := datastore.NameKey("Team", "p", g1)
	p2 := datastore.NameKey("Team", "p", g2) // same ID as p1, other grandparent
	p3 := datastore.IDKey("Team", 7, nil)
	keys := []*datastore.Key{
		datastore.NameKey("User", "a", nil),
		datastore.NameKey("User", "a", p1),
		datastore.NameKey("User", "a", p2),
		datastore.NameKey("User", "a", p3),
	}
	src := make([]datastore.PropertyList, len(keys))
	for i := range keys {
		src[i] = entity(int64(i))
	}
	if _, err := s.PutMulti(ctx, keys, src); err != nil {
		t.Fatal(err)
	}
	if rows := countRows(t, s, "User"); rows != len(keys) {
		t.Fatalf("stored %d rows, want %d", rows, len(keys))
	}
	for i, k := range keys {
		if n := getN(t, s, k); n != int64(i) {
			t.Fatalf("Get %v = %d, want %d", k, n, i)
		}
	}

	// Ancestor queries see only their own subtree, with full key paths.
	got := queryKeys(t, s, testQuery{kind: "User", ancestor: p2})
	if len(got) != 1 || !got[0].Equal(keys[2]) {
		t.Fatalf("ancestor query = %v, want [%v]", got, keys[2])
	}
	all := queryKeys(t, s, testQuery{kind: "User"})
	if len(all) != len(keys) {
		t.Fatalf("query returned %d keys, want %d", len(all), len(keys))
	}
	for _, want := range keys {
		found := false
		for _, k := range all {
			found = found || k.Equal(want)
		}
		if !found {
			t.Fatalf("query keys %v missing %v", all, want)
		}
	}

	// Deleting one leaves the others.
	if err := s.Delete(ctx, keys[1]); err != nil {
		t.Fatal(err)
	}
	if err := s.Get(ctx, keys[1], &datastore.PropertyList{}); err != datastore.ErrNoSuchEntity {
		t.Fatalf("Get deleted = %v, want ErrNoSuchEntity", err)
	}
	if n := getN(t, s, keys[2]); n != 2 {
		t.Fatalf("sibling under other parent = %d, want 2", n)
	}
}

// Ancestor queries match Datastore: all descendants at any depth, plus the
// ancestor itself when it is of the queried kind.
func TestAncestorQueryDescendants(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	g1 := datastore.NameKey("Node", "g1", nil)
	child := datastore.NameKey("Node", "c", g1)
	grandchild := datastore.NameKey("Node", "gc", child)
	viaOtherKind := datastore.NameKey("Node", "x", datastore.NameKey("Team", "t", g1))
	g10 := datastore.NameKey("Node", "g10", nil) // name shares a prefix with g1
	keys := []*datastore.Key{
		g1, child, grandchild, viaOtherKind, g10,
		datastore.NameKey("Node", "c", g10),
	}
	src := make([]datastore.PropertyList, len(keys))
	for i := range keys {
		src[i] = entity(int64(i))
	}
	if _, err := s.PutMulti(ctx, keys, src); err != nil {
		t.Fatal(err)
	}

	check := func(q testQuery, want ...*datastore.Key) {
		t.Helper()
		got := queryKeys(t, s, q)
		if len(got) != len(want) {
			t.Fatalf("ancestor %v kind %s = %v, want %v", q.ancestor, q.kind, got, want)
		}
		for _, w := range want {
			found := false
			for _, k := range got {
				found = found || k.Equal(w)
			}
			if !found {
				t.Fatalf("ancestor %v kind %s = %v, missing %v", q.ancestor, q.kind, got, w)
			}
		}
	}
	check(testQuery{kind: "Node", ancestor: g1}, g1, child, grandchild, viaOtherKind)
	check(testQuery{kind: "Node", ancestor: child}, child, grandchild)
	check(testQuery{kind: "Node", ancestor: grandchild}, grandchild)
	check(testQuery{kind: "Node", ancestor: datastore.NameKey("Team", "t", g1)}, viaOtherKind)
	check(testQuery{kind: "Node", ancestor: datastore.NameKey("Node", "missing", nil)})
}

func TestTransactionSameIDUnderDifferentParents(t *testing.T) {
	s := newTestStore(t)
	k1 := datastore.NameKey("User", "a", datastore.NameKey("Team", "p1", nil))
	k2 := datastore.NameKey("User", "a", datastore.NameKey("Team", "p2", nil))
	_, err := s.RunInTransaction(context.Background(), func(tx ds.TransactionStore) error {
		if _, err := tx.Put(k1, &datastore.PropertyList{{Name: "n", Value: int64(1)}}); err != nil {
			return err
		}
		_, err := tx.Put(k2, &datastore.PropertyList{{Name: "n", Value: int64(2)}})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if getN(t, s, k1) != 1 || getN(t, s, k2) != 2 {
		t.Fatal("transaction puts under different parents overwrote each other")
	}
}

// Separators inside kinds and names must not make two keys encode the same.
func TestKeyEncodingSeparators(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	keys := []*datastore.Key{
		datastore.NameKey("C", "Team:p/c", nil),                                                    // root, looks like a child path
		datastore.NameKey("C", "c", datastore.NameKey("Team", "p", nil)),                           // the child it looks like
		datastore.NameKey("C", "x", datastore.NameKey("A", "a/B:b", nil)),                          // separators in a parent name
		datastore.NameKey("C", "x", datastore.NameKey("B", "b", datastore.NameKey("A", "a", nil))), // ... vs a real path
		datastore.NameKey("C", "50%", nil),
		datastore.NameKey("C", "50%25", nil),
		datastore.IDKey("C", 42, nil),                                    // ID ...
		datastore.NameKey("C", "42", nil),                                // ... vs a name that reads as a number
		datastore.NameKey("C", "%N42", nil),                              // ... vs a name that looks like the marker
		datastore.NameKey("C", "+7", datastore.NameKey("P", "007", nil)), // numeric-looking names in a path
		datastore.NameKey("C", "+7", datastore.IDKey("P", 7, nil)),
	}
	src := make([]datastore.PropertyList, len(keys))
	for i := range keys {
		src[i] = entity(int64(i))
	}
	if _, err := s.PutMulti(ctx, keys, src); err != nil {
		t.Fatal(err)
	}
	for i, k := range keys {
		if n := getN(t, s, k); n != int64(i) {
			t.Fatalf("Get %v = %d, want %d", k, n, i)
		}
	}
	all := queryKeys(t, s, testQuery{kind: "C"})
	if len(all) != len(keys) {
		t.Fatalf("query returned %d keys, want %d", len(all), len(keys))
	}
	for _, want := range keys {
		found := false
		for _, k := range all {
			found = found || k.Equal(want)
		}
		if !found {
			t.Fatalf("query keys %v missing %v", all, want)
		}
	}
}

// A database written before row keys held the full path is upgraded on open.
func TestMigrateRowKeys(t *testing.T) {
	dir := t.TempDir()
	old, err := sql.Open("sqlite", "file:"+filepath.ToSlash(filepath.Join(dir, "default.db")))
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"Org", "Team", "User"} {
		if _, err := old.Exec(fmt.Sprintf(`
			CREATE TABLE %[1]q (key TEXT PRIMARY KEY, parent_key TEXT);
			CREATE TABLE %[2]q (key TEXT NOT NULL, name TEXT NOT NULL, ord INTEGER NOT NULL DEFAULT 0,
				value TEXT, no_index INTEGER NOT NULL DEFAULT 0, data_type TEXT NOT NULL DEFAULT 'string',
				synthetic INTEGER NOT NULL DEFAULT 0);
			CREATE UNIQUE INDEX %[3]q ON %[2]q(key, name, ord);`, kind, kind+"_props", "uq_"+kind+"_props")); err != nil {
			t.Fatal(err)
		}
	}
	// Old format: bare IDs, immediate parent only, unescaped.
	oldRows := []struct {
		kind, key, parent string
		n                 int
	}{
		{"Org", "acme", "", 1},
		{"Team", "core", "Org:acme", 2},
		{"User", "alice", "Team:core", 3}, // grandparent recovered via Team row
		{"User", "bob", "Team:ghost", 4},  // parent has no row
		{"User", "a/b", "", 5},            // root name that needs escaping
		{"User", "42", "", 6},             // numeric root ID, unchanged
	}
	for _, r := range oldRows {
		if _, err := old.Exec(fmt.Sprintf(`INSERT INTO %q (key, parent_key) VALUES (?, ?)`, r.kind), r.key, r.parent); err != nil {
			t.Fatal(err)
		}
		if _, err := old.Exec(fmt.Sprintf(`INSERT INTO %q (key, name, ord, value, data_type) VALUES (?, 'n', 0, ?, 'int')`, r.kind+"_props"), r.key, strconv.Itoa(r.n)); err != nil {
			t.Fatal(err)
		}
	}
	old.Close()

	for open := 0; open < 2; open++ { // the second open must be a no-op
		s := NewStore(dir)
		org := datastore.NameKey("Org", "acme", nil)
		team := datastore.NameKey("Team", "core", org)
		want := map[*datastore.Key]int64{
			org:                                      1,
			team:                                     2,
			datastore.NameKey("User", "alice", team): 3,
			datastore.NameKey("User", "bob", datastore.NameKey("Team", "ghost", nil)): 4,
			datastore.NameKey("User", "a/b", nil):                                     5,
			datastore.IDKey("User", 42, nil):                                          6,
		}
		for k, n := range want {
			if got := getN(t, s, k); got != n {
				t.Fatalf("open %d: Get %v = %d, want %d", open, k, got, n)
			}
		}
		got := queryKeys(t, s, testQuery{kind: "User", ancestor: team})
		if len(got) != 1 || !got[0].Equal(datastore.NameKey("User", "alice", team)) {
			t.Fatalf("open %d: ancestor query = %v", open, got)
		}
		db, _ := s.DB("")
		var v int
		if err := db.QueryRow(`PRAGMA user_version`).Scan(&v); err != nil || v != rowKeyVersion {
			t.Fatalf("open %d: user_version = %d, %v", open, v, err)
		}
		s.Close()
	}
}

// testQuery is a minimal ds.Query (the builder lives in the root package).
type testQuery struct {
	kind     string
	ancestor *datastore.Key
}

func (q testQuery) Kind() string                { return q.kind }
func (q testQuery) Filters() []ds.Filter        { return nil }
func (q testQuery) Orders() []ds.Order          { return nil }
func (q testQuery) GetLimit() int               { return 0 }
func (q testQuery) GetOffset() int              { return 0 }
func (q testQuery) IsKeysOnly() bool            { return false }
func (q testQuery) GetAncestor() *datastore.Key { return q.ancestor }
func (q testQuery) GetCursor() string           { return "" }
func (q testQuery) GetNamespace() string        { return "" }

// readingEntity's Save reads the store, as a dsorm BeforeSave hook that
// checks uniqueness does (Base.Save runs BeforeSave).
type readingEntity struct {
	s *Store
	n int64
}

func (e *readingEntity) Load(pl []datastore.Property) error { return nil }
func (e *readingEntity) Save() ([]datastore.Property, error) {
	err := e.s.Get(context.Background(), datastore.NameKey("Other", "x", nil), &datastore.PropertyList{})
	if err != nil && err != datastore.ErrNoSuchEntity {
		return nil, err
	}
	return []datastore.Property{{Name: "n", Value: e.n}}, nil
}

func withinDeadline(t *testing.T, what string, f func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("%s: deadlocked (Save ran while a write transaction held the connection)", what)
	}
}

// Regression: PutMulti opened its write transaction before calling Save(),
// so a hook reading the store waited forever for the single connection.
func TestSaveHookCanReadStore(t *testing.T) {
	// Not newTestStore: after a deadlock, Close would block on the stuck
	// connection and hang the test instead of failing it.
	s := NewStore(t.TempDir())
	ctx := context.Background()
	withinDeadline(t, "PutMulti", func() error {
		keys := []*datastore.Key{datastore.IncompleteKey("Item", nil), datastore.NameKey("Item", "a", nil)}
		_, err := s.PutMulti(ctx, keys, []*readingEntity{{s, 1}, {s, 2}})
		return err
	})
	withinDeadline(t, "RunInTransaction", func() error {
		_, err := s.RunInTransaction(ctx, func(tx ds.TransactionStore) error {
			_, err := tx.Put(datastore.NameKey("Item", "b", nil), &readingEntity{s, 3})
			return err
		})
		return err
	})
	if rows := countRows(t, s, "Item"); rows != 3 {
		t.Fatalf("stored %d rows, want 3", rows)
	}
	s.Close()
}

// GetMulti takes the destination slice forms Cloud Datastore does, in and out
// of a transaction: []T, []*T and []interface{} of pointers. A nil
// []interface{} element is an invalid entity type, not a panic.
func TestGetMultiDestinationForms(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	type rec struct{ N int64 }
	k1 := datastore.NameKey("Rec", "a", nil)
	k2 := datastore.NameKey("Rec", "b", nil)
	if _, err := s.PutMulti(ctx, []*datastore.Key{k1, k2}, []*rec{{N: 1}, {N: 2}}); err != nil {
		t.Fatal(err)
	}
	keys := []*datastore.Key{k1, k2}

	check := func(t *testing.T, get func(keys []*datastore.Key, dst interface{}) error) {
		t.Helper()
		vals := make([]rec, 2)
		if err := get(keys, vals); err != nil || vals[0].N != 1 || vals[1].N != 2 {
			t.Errorf("[]T: %v, %v", vals, err)
		}
		ptrs := []*rec{{}, {}}
		if err := get(keys, ptrs); err != nil || ptrs[0].N != 1 || ptrs[1].N != 2 {
			t.Errorf("[]*T: %v %v, %v", ptrs[0], ptrs[1], err)
		}
		a, b := &rec{}, &rec{}
		if err := get(keys, []interface{}{a, b}); err != nil || a.N != 1 || b.N != 2 {
			t.Errorf("[]interface{}: %v %v, %v", a, b, err)
		}
		err := get(keys, []interface{}{nil, &rec{}})
		me, ok := err.(datastore.MultiError)
		if !ok || me[0] != datastore.ErrInvalidEntityType || me[1] != nil {
			t.Errorf("nil []interface{} element: err = %v, want MultiError{ErrInvalidEntityType, nil}", err)
		}
	}
	t.Run("Store", func(t *testing.T) {
		check(t, func(keys []*datastore.Key, dst interface{}) error { return s.GetMulti(ctx, keys, dst) })
	})
	t.Run("Transaction", func(t *testing.T) {
		tx, err := s.NewTransaction(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		check(t, tx.GetMulti)
	})
}
