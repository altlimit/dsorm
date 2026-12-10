package dsorm_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/altlimit/dsorm"
)

// BlobExtraModel is the "narrow" (older) version of a kind with marshaled
// struct fields. Tests write the "wide" (newer) version, whose structs declare
// keys the narrow ones don't, with a function-local type of the same name.
type BlobExtraModel struct {
	dsorm.Base
	ID     int64            `model:"id"`
	Conf   *blobConf        `model:"conf,marshal" datastore:"-"`
	Plain  blobConf         `model:"plain,marshal" datastore:"-"`
	Secret *blobConf        `model:"secret,encrypt" datastore:"-"`
	Tags   map[string]int   `model:"tags,marshal" datastore:"-"`
	Items  []blobConf       `model:"items,marshal" datastore:"-"`
	Custom *blobCustomJSON  `model:"custom,marshal" datastore:"-"`
	Nested *blobConfWithSub `model:"nested,marshal" datastore:"-"`
}

// blobNarrow names BlobExtraModel inside functions that shadow it.
type blobNarrow = BlobExtraModel

type blobConf struct {
	blobEmbedded
	A     string `json:"a,omitempty"`
	Skip  string `json:"-"`
	NoTag string
}

type blobEmbedded struct {
	Promoted string `json:"promoted,omitempty"`
}

type blobConfWithSub struct {
	Sub blobConf `json:"sub"`
}

// blobCustomJSON has its own encoding, so dsorm leaves its format alone.
type blobCustomJSON struct{ V string }

func (c blobCustomJSON) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{"v": c.V})
}
func (c *blobCustomJSON) UnmarshalJSON(b []byte) error {
	var m map[string]string
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	c.V = m["v"]
	return nil
}

// rawBlobs reads the stored JSON of BlobExtraModel's marshaled properties
// (encrypted ones excepted) as generic maps or slices.
func rawBlobs(t *testing.T, ctx context.Context, db *dsorm.Client, id int64) map[string]any {
	t.Helper()
	type BlobExtraModel struct {
		dsorm.Base
		ID     int64  `model:"id"`
		Conf   string `datastore:"conf,noindex"`
		Plain  string `datastore:"plain,noindex"`
		Tags   string `datastore:"tags,noindex"`
		Items  string `datastore:"items,noindex"`
		Custom string `datastore:"custom,noindex"`
		Nested string `datastore:"nested,noindex"`
	}
	m := &BlobExtraModel{ID: id}
	if err := db.Get(ctx, m); err != nil {
		t.Fatalf("raw get: %v", err)
	}
	out := map[string]any{}
	for name, s := range map[string]string{"conf": m.Conf, "plain": m.Plain, "tags": m.Tags,
		"items": m.Items, "custom": m.Custom, "nested": m.Nested} {
		if s == "" {
			continue
		}
		var v any
		if err := json.Unmarshal([]byte(s), &v); err != nil {
			t.Fatalf("raw %s = %q: %v", name, s, err)
		}
		out[name] = v
	}
	return out
}

func obj(t *testing.T, raw map[string]any, name string) map[string]any {
	t.Helper()
	m, ok := raw[name].(map[string]any)
	if !ok {
		t.Fatalf("%s = %#v, want an object", name, raw[name])
	}
	return m
}

func TestBlobUnknownKeys(t *testing.T) {
	runAllStores(t, testBlobUnknownKeys)
}

func testBlobUnknownKeys(t *testing.T, db *dsorm.Client) {
	ctx := context.Background()

	// putWide stores what a newer version writes: every struct has a key the
	// narrow version doesn't declare.
	putWide := func(t *testing.T, id int64) {
		t.Helper()
		type wideConf struct {
			Promoted string `json:"promoted,omitempty"`
			A        string `json:"a,omitempty"`
			NoTag    string
			New      string         `json:"new,omitempty"`
			NewObj   map[string]int `json:"new_obj,omitempty"`
		}
		type wideNested struct {
			Sub wideConf `json:"sub"`
			Top string   `json:"top"`
		}
		type BlobExtraModel struct {
			dsorm.Base
			ID     int64             `model:"id"`
			Conf   *wideConf         `model:"conf,marshal" datastore:"-"`
			Plain  wideConf          `model:"plain,marshal" datastore:"-"`
			Secret *wideConf         `model:"secret,encrypt" datastore:"-"`
			Tags   map[string]int    `model:"tags,marshal" datastore:"-"`
			Items  []wideConf        `model:"items,marshal" datastore:"-"`
			Custom map[string]string `model:"custom,marshal" datastore:"-"`
			Nested *wideNested       `model:"nested,marshal" datastore:"-"`
		}
		w := &BlobExtraModel{
			ID:     id,
			Conf:   &wideConf{Promoted: "p", A: "a1", NoTag: "nt", New: "kept", NewObj: map[string]int{"x": 1}},
			Plain:  wideConf{New: "plain-kept"},
			Secret: &wideConf{A: "s", New: "secret-kept"},
			Tags:   map[string]int{"one": 1, "two": 2},
			Items:  []wideConf{{A: "i", New: "item-new"}},
			Custom: map[string]string{"v": "c", "extra": "custom-extra"},
			Nested: &wideNested{Sub: wideConf{A: "sa", New: "deep"}, Top: "top-kept"},
		}
		if err := db.Put(ctx, w); err != nil {
			t.Fatalf("put wide: %v", err)
		}
	}
	getSecretNew := func(t *testing.T, id int64) string {
		t.Helper()
		type wideConf struct {
			New string `json:"new,omitempty"`
		}
		type BlobExtraModel struct {
			dsorm.Base
			ID     int64     `model:"id"`
			Secret *wideConf `model:"secret,encrypt" datastore:"-"`
		}
		m := &BlobExtraModel{ID: id}
		if err := db.Get(ctx, m); err != nil {
			t.Fatalf("get wide secret: %v", err)
		}
		if m.Secret == nil {
			return ""
		}
		return m.Secret.New
	}
	loadNarrow := func(t *testing.T, id int64) *BlobExtraModel {
		t.Helper()
		n := &BlobExtraModel{ID: id}
		if err := db.Get(ctx, n); err != nil {
			t.Fatalf("get narrow: %v", err)
		}
		return n
	}

	t.Run("NarrowSaveKeepsUnknownKeys", func(t *testing.T) {
		id := time.Now().UnixNano()
		putWide(t, id)
		n := loadNarrow(t, id)
		if n.Conf == nil || n.Conf.A != "a1" || n.Conf.Promoted != "p" || n.Conf.NoTag != "nt" {
			t.Fatalf("narrow load: %+v", n.Conf)
		}
		n.Conf.A = "a2"
		if err := db.Put(ctx, n); err != nil {
			t.Fatalf("put narrow: %v", err)
		}
		raw := rawBlobs(t, ctx, db, id)
		conf := obj(t, raw, "conf")
		if conf["a"] != "a2" {
			t.Errorf("conf.a = %v, want the narrow version's edit a2", conf["a"])
		}
		if conf["new"] != "kept" {
			t.Errorf("conf.new = %v, want kept", conf["new"])
		}
		if o, _ := conf["new_obj"].(map[string]any); o["x"] != float64(1) {
			t.Errorf("conf.new_obj = %#v, want {x:1}", conf["new_obj"])
		}
		// Declared keys (tagged, untagged, promoted from an embedded struct)
		// are written by the narrow version once, never carried twice.
		if conf["promoted"] != "p" || conf["NoTag"] != "nt" {
			t.Errorf("declared keys = %v", conf)
		}
		if got := obj(t, raw, "plain")["new"]; got != "plain-kept" {
			t.Errorf("plain.new = %v, want plain-kept", got)
		}
		if got := getSecretNew(t, id); got != "secret-kept" {
			t.Errorf("secret.new = %q, want secret-kept (encrypted blob)", got)
		}
		if tags := obj(t, raw, "tags"); tags["two"] != float64(2) {
			t.Errorf("tags = %v, a map keeps every key", tags)
		}
		nested := obj(t, raw, "nested")
		if nested["top"] != "top-kept" {
			t.Errorf("nested.top = %v, want top-kept", nested["top"])
		}
		// Documented limits: nested objects, slice elements and types with
		// their own JSON encoding are not merged.
		if sub, _ := nested["sub"].(map[string]any); sub["new"] != nil {
			t.Errorf("nested.sub.new = %v: nested keys are not carried, the docs say so", sub["new"])
		}
		if items, _ := raw["items"].([]any); len(items) != 1 || items[0].(map[string]any)["new"] != nil {
			t.Errorf("items = %v: slice elements are not merged", raw["items"])
		}
		if custom := obj(t, raw, "custom"); custom["extra"] != nil || custom["v"] != "c" {
			t.Errorf("custom = %v: a type with its own encoding is left alone", custom)
		}
	})

	t.Run("RepeatedSavesKeepCarrying", func(t *testing.T) {
		id := time.Now().UnixNano()
		putWide(t, id)
		n := loadNarrow(t, id)
		for i := 0; i < 3; i++ {
			n.Conf.A = string(rune('x' + i))
			if err := db.Put(ctx, n); err != nil {
				t.Fatalf("put #%d: %v", i, err)
			}
		}
		if got := obj(t, rawBlobs(t, ctx, db, id), "conf")["new"]; got != "kept" {
			t.Errorf("conf.new after repeated saves of one struct = %v, want kept", got)
		}
	})

	t.Run("InTransaction", func(t *testing.T) {
		id := time.Now().UnixNano()
		putWide(t, id)
		if _, err := db.Transact(ctx, func(tx *dsorm.Transaction) error {
			n := &BlobExtraModel{ID: id}
			if err := tx.Get(n); err != nil {
				return err
			}
			n.Conf.A = "tx"
			return tx.Put(n)
		}); err != nil {
			t.Fatalf("transact: %v", err)
		}
		if got := obj(t, rawBlobs(t, ctx, db, id), "conf")["new"]; got != "kept" {
			t.Errorf("conf.new after a transaction = %v, want kept", got)
		}
	})

	t.Run("NilPointerClears", func(t *testing.T) {
		id := time.Now().UnixNano()
		putWide(t, id)
		n := loadNarrow(t, id)
		n.Conf = nil
		if err := db.Put(ctx, n); err != nil {
			t.Fatalf("put: %v", err)
		}
		if _, ok := rawBlobs(t, ctx, db, id)["conf"]; ok {
			t.Error("conf still stored after the narrow version set it to nil")
		}
	})

	t.Run("ZeroStructStillCarries", func(t *testing.T) {
		id := time.Now().UnixNano()
		putWide(t, id) // plain is {"new":"plain-kept"}: zero to the narrow struct
		n := loadNarrow(t, id)
		if err := db.Put(ctx, n); err != nil {
			t.Fatalf("put: %v", err)
		}
		if got := obj(t, rawBlobs(t, ctx, db, id), "plain")["new"]; got != "plain-kept" {
			t.Errorf("plain.new = %v, want plain-kept", got)
		}
	})

	t.Run("NewEntityUnaffected", func(t *testing.T) {
		id := time.Now().UnixNano()
		n := &BlobExtraModel{ID: id, Conf: &blobConf{A: "fresh"}}
		if err := db.Put(ctx, n); err != nil {
			t.Fatalf("put: %v", err)
		}
		raw := rawBlobs(t, ctx, db, id)
		if conf := obj(t, raw, "conf"); len(conf) != 2 || conf["a"] != "fresh" {
			t.Errorf("conf = %v, want only the struct's own keys", conf)
		}
		if _, ok := raw["plain"]; ok {
			t.Error("a zero struct with nothing to carry is still omitted")
		}
	})

	t.Run("CaseInsensitiveKeyIsKnown", func(t *testing.T) {
		id := time.Now().UnixNano()
		type wideConf struct {
			Upper string `json:"A"`
		}
		type BlobExtraModel struct {
			dsorm.Base
			ID   int64     `model:"id"`
			Conf *wideConf `model:"conf,marshal" datastore:"-"`
		}
		if err := db.Put(ctx, &BlobExtraModel{ID: id, Conf: &wideConf{Upper: "upper"}}); err != nil {
			t.Fatalf("put: %v", err)
		}
		n := loadNarrow(t, id)
		if n.Conf.A != "upper" {
			t.Fatalf("encoding/json decodes \"A\" into a; got %q", n.Conf.A)
		}
		n.Conf.A = "lower"
		if err := db.Put(ctx, n); err != nil {
			t.Fatalf("put: %v", err)
		}
		conf := obj(t, rawBlobs(t, ctx, db, id), "conf")
		if _, dup := conf["A"]; dup || conf["a"] != "lower" {
			t.Errorf("conf = %v: a key differing only in case is the struct's own, not carried", conf)
		}
	})
}

// A stored entity whose marshaled property isn't an object (a field that was
// a list, or null) carries nothing and saves normally.
func TestBlobUnknownKeys_NonObjectStored(t *testing.T) {
	runAllStores(t, func(t *testing.T, db *dsorm.Client) {
		ctx := context.Background()
		id := time.Now().UnixNano()
		type BlobExtraModel struct {
			dsorm.Base
			ID   int64  `model:"id"`
			Conf string `datastore:"conf,noindex"`
		}
		if err := db.Put(ctx, &BlobExtraModel{ID: id, Conf: "null"}); err != nil {
			t.Fatalf("put: %v", err)
		}
		m := &blobNarrow{ID: id}
		if err := db.Get(ctx, m); err != nil {
			t.Fatalf("get: %v", err)
		}
		m.Conf = &blobConf{A: "set"}
		if err := db.Put(ctx, m); err != nil {
			t.Fatalf("put: %v", err)
		}
		if got := obj(t, rawBlobs(t, ctx, db, id), "conf"); got["a"] != "set" {
			t.Errorf("conf = %v", got)
		}
	})
}

// BlobTagModel's blob types configure carry-over with dsorm tags.
type BlobTagModel struct {
	dsorm.Base
	ID     int64           `model:"id"`
	Conf   *blobDropConf   `model:"conf,marshal" datastore:"-"`
	Strict *blobStrictConf `model:"strict,marshal" datastore:"-"`
}

type blobDropConf struct {
	_ struct{} `dsorm:"drop=legacy_mode,old_flag"` // retired: removed on save
	A string   `json:"a"`
}

type blobStrictConf struct {
	_ struct{} `dsorm:"nocarry"`
	A string   `json:"a"`
}

type blobBadTagConf struct {
	_ struct{} `dsorm:"drop=a"` // drops a key it declares
	A string   `json:"a"`
}

// TestBlobTags: drop=... removes retired keys on save while other unknown keys
// are still carried; nocarry keeps only declared keys; a malformed tag fails
// Put and Get rather than being ignored.
func TestBlobTags(t *testing.T) {
	runAllStores(t, func(t *testing.T, db *dsorm.Client) {
		ctx := context.Background()
		id := time.Now().UnixNano()
		func() {
			type wide struct {
				A          string `json:"a"`
				LegacyMode string `json:"legacy_mode"`
				OldFlag    bool   `json:"Old_Flag"` // case differs from the drop tag
				New        string `json:"new"`
			}
			type BlobTagModel struct {
				dsorm.Base
				ID     int64 `model:"id"`
				Conf   *wide `model:"conf,marshal" datastore:"-"`
				Strict *wide `model:"strict,marshal" datastore:"-"`
			}
			w := &wide{A: "a", LegacyMode: "x", OldFlag: true, New: "n"}
			if err := db.Put(ctx, &BlobTagModel{ID: id, Conf: w, Strict: w}); err != nil {
				t.Fatalf("put wide: %v", err)
			}
		}()

		m := &BlobTagModel{ID: id}
		if err := db.Get(ctx, m); err != nil {
			t.Fatalf("get: %v", err)
		}
		m.Conf.A, m.Strict.A = "a2", "a2"
		if err := db.Put(ctx, m); err != nil {
			t.Fatalf("put: %v", err)
		}

		type raw struct {
			dsorm.Base
			ID     int64  `model:"id"`
			Conf   string `datastore:"conf,noindex"`
			Strict string `datastore:"strict,noindex"`
		}
		var r struct {
			Conf, Strict map[string]any
		}
		func() {
			type BlobTagModel raw
			s := &BlobTagModel{ID: id}
			if err := db.Get(ctx, s); err != nil {
				t.Fatalf("raw get: %v", err)
			}
			if err := json.Unmarshal([]byte(s.Conf), &r.Conf); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal([]byte(s.Strict), &r.Strict); err != nil {
				t.Fatal(err)
			}
		}()
		if want := map[string]any{"a": "a2", "new": "n"}; fmt.Sprint(r.Conf) != fmt.Sprint(want) {
			t.Errorf("conf = %v, want %v (retired keys dropped, new key carried)", r.Conf, want)
		}
		if want := map[string]any{"a": "a2"}; fmt.Sprint(r.Strict) != fmt.Sprint(want) {
			t.Errorf("strict = %v, want %v (nocarry)", r.Strict, want)
		}

		type BlobBadTagModel struct {
			dsorm.Base
			ID   int64           `model:"id"`
			Conf *blobBadTagConf `model:"conf,marshal" datastore:"-"`
		}
		err := db.Put(ctx, &BlobBadTagModel{ID: id, Conf: &blobBadTagConf{A: "a"}})
		if err == nil || !strings.Contains(err.Error(), "a key the struct declares") {
			t.Errorf("Put with a malformed dsorm tag: err = %v", err)
		}
		func() {
			type BlobBadTagModel struct {
				dsorm.Base
				ID   int64  `model:"id"`
				Conf string `datastore:"conf,noindex"`
			}
			if err := db.Put(ctx, &BlobBadTagModel{ID: id, Conf: `{"a":"x"}`}); err != nil {
				t.Fatal(err)
			}
		}()
		err = db.Get(ctx, &BlobBadTagModel{ID: id})
		if err == nil || !strings.Contains(err.Error(), "a key the struct declares") {
			t.Errorf("Get with a malformed dsorm tag: err = %v", err)
		}
	})
}
