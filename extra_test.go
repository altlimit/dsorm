package dsorm_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/datastore"
	"github.com/altlimit/dsorm"
)

// ExtraPropModel is the "narrow" (current) version of a kind whose stored
// entities may carry properties it has no field for. Tests write the "wide"
// version with a function-local type of the same name: the kind is the type
// name, so both versions read and write the same entities.
type ExtraPropModel struct {
	dsorm.Base
	ID     int64 `model:"id"`
	Name   string
	Secret string `model:"secret,encrypt"`
}

// extraNarrow names the package-level ExtraPropModel inside functions that
// shadow it with a local wide version.
type extraNarrow = ExtraPropModel

// ExtraMigrateModel renamed Legacy to Renamed; OnLoad migrates old entities.
type ExtraMigrateModel struct {
	dsorm.Base
	ID      int64 `model:"id"`
	Renamed string
}

func (m *ExtraMigrateModel) OnLoad(ctx context.Context) error {
	if p, ok := m.ExtraProperty("Legacy"); ok && m.Renamed == "" {
		m.Renamed, _ = p.Value.(string)
		m.DropExtraProperties("Legacy")
	}
	return nil
}

// ExtraMismatchModel changed Name from int64 to string.
type ExtraMismatchModel struct {
	dsorm.Base
	ID   int64 `model:"id"`
	Name string
}

type extraWide struct {
	Name    string
	Legacy  string
	OldTags []string
	Note    string
}

func putExtraWide(ctx context.Context, db *dsorm.Client, id int64, w extraWide) error {
	type ExtraPropModel struct {
		dsorm.Base
		ID      int64 `model:"id"`
		Name    string
		Legacy  string
		OldTags []string
		Note    string `datastore:",noindex"`
	}
	return db.Put(ctx, &ExtraPropModel{ID: id, Name: w.Name, Legacy: w.Legacy, OldTags: w.OldTags, Note: w.Note})
}

func getExtraWide(ctx context.Context, db *dsorm.Client, id int64) (extraWide, error) {
	type ExtraPropModel struct {
		dsorm.Base
		ID      int64 `model:"id"`
		Name    string
		Legacy  string
		OldTags []string
		Note    string `datastore:",noindex"`
	}
	m := &ExtraPropModel{ID: id}
	if err := db.Get(ctx, m); err != nil {
		return extraWide{}, err
	}
	return extraWide{Name: m.Name, Legacy: m.Legacy, OldTags: m.OldTags, Note: m.Note}, nil
}

func TestExtraProperties(t *testing.T) {
	runAllStores(t, testExtraProperties)
}

func testExtraProperties(t *testing.T, db *dsorm.Client) {
	ctx := context.Background()
	base := time.Now().UnixNano()
	legacy := fmt.Sprintf("legacy-%d", base)
	wide := extraWide{Name: "alice", Legacy: legacy, OldTags: []string{"a", "b"}, Note: "note"}

	id := base
	if err := putExtraWide(ctx, db, id, wide); err != nil {
		t.Fatalf("put wide: %v", err)
	}

	t.Run("LoadKeepsExtras", func(t *testing.T) {
		n := &extraNarrow{ID: id}
		if err := db.Get(ctx, n); err != nil {
			t.Fatalf("Get narrow: %v", err)
		}
		if n.Name != "alice" {
			t.Errorf("Name = %q, want alice", n.Name)
		}
		if got := len(n.ExtraProperties()); got != 3 {
			t.Fatalf("ExtraProperties() has %d entries, want 3: %v", got, n.ExtraProperties())
		}
		if p, ok := n.ExtraProperty("Legacy"); !ok || p.Value != legacy {
			t.Errorf("Legacy = %v, %v; want %q", p.Value, ok, legacy)
		}
		if p, ok := n.ExtraProperty("OldTags"); !ok {
			t.Error("OldTags missing")
		} else if vs, _ := p.Value.([]interface{}); len(vs) != 2 || vs[0] != "a" || vs[1] != "b" {
			t.Errorf("OldTags = %#v, want [a b]", p.Value)
		}
		if p, ok := n.ExtraProperty("Note"); !ok || !p.NoIndex {
			t.Errorf("Note = %+v, %v; want NoIndex", p, ok)
		}
		if _, ok := n.ExtraProperty("Name"); ok {
			t.Error("mapped field Name reported as extra")
		}
		// The returned slice is a copy.
		ps := n.ExtraProperties()
		ps[0].Value = "changed"
		if p, _ := n.ExtraProperty(ps[0].Name); p.Value == "changed" {
			t.Error("changing ExtraProperties() result changed the entity")
		}
	})

	t.Run("SaveWritesExtrasBack", func(t *testing.T) {
		n := &extraNarrow{ID: id}
		if err := db.Get(ctx, n); err != nil {
			t.Fatalf("Get narrow: %v", err)
		}
		n.Name = "bob"
		if err := db.Put(ctx, n); err != nil {
			t.Fatalf("Put narrow: %v", err)
		}
		w, err := getExtraWide(ctx, db, id)
		if err != nil {
			t.Fatalf("Get wide: %v", err)
		}
		want := extraWide{Name: "bob", Legacy: legacy, OldTags: []string{"a", "b"}, Note: "note"}
		if fmt.Sprint(w) != fmt.Sprint(want) {
			t.Errorf("wide after narrow Put = %+v, want %+v", w, want)
		}
	})

	t.Run("GetMultiAndQuery", func(t *testing.T) {
		got, err := dsorm.GetMulti[*extraNarrow](ctx, db, []int64{id})
		if err != nil {
			t.Fatalf("GetMulti: %v", err)
		}
		if len(got) != 1 || got[0] == nil || len(got[0].ExtraProperties()) != 3 {
			t.Fatalf("GetMulti = %v, want one entity with 3 extras", got)
		}
		q := dsorm.NewQuery("ExtraPropModel").FilterField("Legacy", "=", legacy)
		res, _, err := dsorm.Query[*extraNarrow](ctx, db, q, "")
		if err != nil {
			t.Fatalf("Query: %v", err)
		}
		if len(res) != 1 || res[0].ID != id {
			t.Fatalf("Query on extra property = %v, want entity %d", res, id)
		}
		if p, _ := res[0].ExtraProperty("Legacy"); p.Value != legacy {
			t.Errorf("queried Legacy = %v, want %q", p.Value, legacy)
		}
	})

	t.Run("Drop", func(t *testing.T) {
		n := &extraNarrow{ID: id}
		if err := db.Get(ctx, n); err != nil {
			t.Fatalf("Get narrow: %v", err)
		}
		n.DropExtraProperties("Legacy", "NoSuchProp")
		if err := db.Put(ctx, n); err != nil {
			t.Fatalf("Put narrow: %v", err)
		}
		w, err := getExtraWide(ctx, db, id)
		if err != nil {
			t.Fatalf("Get wide: %v", err)
		}
		if w.Legacy != "" || len(w.OldTags) != 2 || w.Note != "note" {
			t.Errorf("after DropExtraProperties(Legacy): %+v", w)
		}

		if err := db.Get(ctx, n); err != nil {
			t.Fatalf("Get narrow: %v", err)
		}
		n.DropAllExtraProperties()
		if err := db.Put(ctx, n); err != nil {
			t.Fatalf("Put narrow: %v", err)
		}
		w, err = getExtraWide(ctx, db, id)
		if err != nil {
			t.Fatalf("Get wide: %v", err)
		}
		if w.Legacy != "" || len(w.OldTags) != 0 || w.Note != "" || w.Name != "bob" {
			t.Errorf("after DropAllExtraProperties: %+v", w)
		}
	})

	t.Run("ReloadResetsExtras", func(t *testing.T) {
		rid := base + 1
		if err := putExtraWide(ctx, db, rid, extraWide{Name: "x", Legacy: "l"}); err != nil {
			t.Fatal(err)
		}
		n := &extraNarrow{ID: rid}
		if err := db.Get(ctx, n); err != nil {
			t.Fatal(err)
		}
		if _, ok := n.ExtraProperty("Legacy"); !ok {
			t.Fatal("Legacy missing")
		}
		// Another handle removes the extras from the stored entity.
		other := &extraNarrow{ID: rid}
		if err := db.Get(ctx, other); err != nil {
			t.Fatal(err)
		}
		other.DropAllExtraProperties()
		if err := db.Put(ctx, other); err != nil {
			t.Fatal(err)
		}
		// Reloading the first struct must not keep its stale extras.
		if err := db.Get(ctx, n); err != nil {
			t.Fatal(err)
		}
		if ps := n.ExtraProperties(); len(ps) != 0 {
			t.Errorf("extras after reloading an entity without any: %v", ps)
		}
	})

	t.Run("OnLoadMigration", func(t *testing.T) {
		mid := base + 3
		func() {
			type ExtraMigrateModel struct {
				dsorm.Base
				ID     int64 `model:"id"`
				Legacy string
			}
			if err := db.Put(ctx, &ExtraMigrateModel{ID: mid, Legacy: "old-value"}); err != nil {
				t.Fatal(err)
			}
		}()
		m := &ExtraMigrateModel{ID: mid}
		if err := db.Get(ctx, m); err != nil {
			t.Fatalf("Get: %v", err)
		}
		if m.Renamed != "old-value" {
			t.Errorf("Renamed = %q, want old-value", m.Renamed)
		}
		if err := db.Put(ctx, m); err != nil {
			t.Fatal(err)
		}
		var raw datastore.PropertyList
		if err := db.Store().Get(ctx, db.Key(m), &raw); err != nil {
			t.Fatal(err)
		}
		for _, p := range raw {
			if p.Name == "Legacy" {
				t.Errorf("Legacy still stored after migration: %v", p.Value)
			}
		}
	})

	t.Run("TypeMismatchStillFails", func(t *testing.T) {
		mid := base + 4
		func() {
			type ExtraMismatchModel struct {
				dsorm.Base
				ID   int64 `model:"id"`
				Name int64
			}
			if err := db.Put(ctx, &ExtraMismatchModel{ID: mid, Name: 7}); err != nil {
				t.Fatal(err)
			}
		}()
		err := db.Get(ctx, &ExtraMismatchModel{ID: mid})
		if err == nil || !strings.Contains(err.Error(), "type mismatch") {
			t.Errorf("Get with changed field type: err = %v, want type mismatch", err)
		}
	})

	t.Run("Setter", func(t *testing.T) {
		sid := base + 5
		flag := fmt.Sprintf("flag-%d", base)
		if err := db.Put(ctx, &extraNarrow{ID: sid, Name: "s"}); err != nil {
			t.Fatal(err)
		}
		n := &extraNarrow{ID: sid}
		if err := db.Get(ctx, n); err != nil {
			t.Fatal(err)
		}
		for _, p := range []datastore.Property{
			{Name: "Name", Value: "x"},    // model field
			{Name: "ID", Value: int64(1)}, // model:"id"
			{Name: "secret", Value: "x"},  // encrypt property name
			{Name: "Secret", Value: "x"},  // encrypt field name
			{Name: "Flag", Value: 1},      // int, not int64
			{Name: "Flag", Value: []interface{}{[]interface{}{"x"}}},
			{Name: "", Value: "x"},
			{Name: "__key__", Value: "x"},
		} {
			if err := n.SetExtraProperty(p); err == nil {
				t.Errorf("SetExtraProperty(%q, %T) succeeded, want error", p.Name, p.Value)
			}
		}
		if err := n.SetExtraProperty(datastore.Property{Name: "Flag", Value: "first"}); err != nil {
			t.Fatal(err)
		}
		if err := n.SetExtraProperty(datastore.Property{Name: "Flag", Value: flag}); err != nil {
			t.Fatal(err)
		}
		if err := n.SetExtraProperty(datastore.Property{Name: "Count", Value: []interface{}{int64(1), int64(2)}, NoIndex: true}); err != nil {
			t.Fatal(err)
		}
		if got := len(n.ExtraProperties()); got != 2 {
			t.Errorf("after replacing Flag: %d extras, want 2", got)
		}
		if err := db.Put(ctx, n); err != nil {
			t.Fatalf("Put: %v", err)
		}
		q := dsorm.NewQuery("ExtraPropModel").FilterField("Flag", "=", flag)
		res, _, err := dsorm.Query[*extraNarrow](ctx, db, q, "")
		if err != nil {
			t.Fatalf("Query: %v", err)
		}
		if len(res) != 1 || res[0].ID != sid {
			t.Fatalf("Query on set property = %v, want entity %d", res, sid)
		}
		if p, _ := res[0].ExtraProperty("Count"); fmt.Sprint(p.Value) != "[1 2]" || !p.NoIndex {
			t.Errorf("Count = %+v, want [1 2] NoIndex", p)
		}
	})

	t.Run("SetterOnFreshModel", func(t *testing.T) {
		fid := base + 6
		n := &extraNarrow{ID: fid, Name: "fresh"}
		if err := n.SetExtraProperty(datastore.Property{Name: "Legacy", Value: "from-setter"}); err != nil {
			t.Fatal(err)
		}
		if err := db.Put(ctx, n); err != nil {
			t.Fatalf("Put: %v", err)
		}
		w, err := getExtraWide(ctx, db, fid)
		if err != nil {
			t.Fatal(err)
		}
		if w.Legacy != "from-setter" || w.Name != "fresh" {
			t.Errorf("wide = %+v", w)
		}

		bad := &extraNarrow{ID: base + 7}
		// Not yet through the client, so the name check waits for Put.
		if err := bad.SetExtraProperty(datastore.Property{Name: "Name", Value: "x"}); err != nil {
			t.Fatalf("SetExtraProperty on fresh model: %v", err)
		}
		if err := db.Put(ctx, bad); err == nil || !strings.Contains(err.Error(), "mapped by model") {
			t.Errorf("Put with extra named like a field: err = %v, want mapped-by-model error", err)
		}
	})
}
