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

// UnknownModel is the "narrow" (older) version. Its blob types hold their own
// undeclared keys in dsorm.Unknown fields; the tests write the "wide" (newer)
// version with function-local types of the same names.
type UnknownModel struct {
	dsorm.Base
	ID      int64               `model:"id"`
	Items   []unkItem           `model:"items,marshal" datastore:"-"`
	Secret  []unkItem           `model:"secret,encrypt" datastore:"-"`
	Conf    *unkConf            `model:"conf,marshal" datastore:"-"`
	ByCode  map[string]unkItem  `model:"by_code,marshal" datastore:"-"`
	ByRef   map[string]*unkItem `model:"by_ref,marshal" datastore:"-"`
	Wrapped *unkWrapped         `model:"wrapped,marshal" datastore:"-"`
}

type unkItem struct {
	_   struct{}      `dsorm:"drop=old"` // retired key, removed on save
	Ext dsorm.Unknown `json:"-"`
	ID  string        `json:"id"`
	Qty int           `json:"qty"`
}

type unkConf struct {
	Ext  dsorm.Unknown `json:"-"`
	Mode string        `json:"mode"`
	Sub  *unkSub       `json:"sub"`
	List []unkSub      `json:"list"`
}

type unkSub struct {
	Ext dsorm.Unknown `json:"-"`
	A   string        `json:"a"`
}

// unkBase is embedded: its Unknown holds the undeclared keys of the
// embedding struct's object, which its fields share.
type unkBase struct {
	Ext dsorm.Unknown `json:"-"`
}

type unkWrapped struct {
	unkBase
	Name string `json:"name"`
}

type wideItem struct {
	ID       string         `json:"id"`
	Qty      int            `json:"qty"`
	GiftNote string         `json:"gift_note,omitempty"`
	Meta     map[string]int `json:"meta,omitempty"`
	Old      string         `json:"old,omitempty"`
}

type wideSub struct {
	A   string `json:"a"`
	New string `json:"new,omitempty"`
}

type wideConf struct {
	Mode string    `json:"mode"`
	Sub  *wideSub  `json:"sub"`
	List []wideSub `json:"list"`
	Top  string    `json:"top,omitempty"`
}

type wideUnknownModel struct {
	dsorm.Base
	ID      int64                `model:"id"`
	Items   []wideItem           `model:"items,marshal" datastore:"-"`
	Secret  []wideItem           `model:"secret,encrypt" datastore:"-"`
	Conf    *wideConf            `model:"conf,marshal" datastore:"-"`
	ByCode  map[string]wideItem  `model:"by_code,marshal" datastore:"-"`
	ByRef   map[string]*wideItem `model:"by_ref,marshal" datastore:"-"`
	Wrapped map[string]string    `model:"wrapped,marshal" datastore:"-"`
}

func putWideUnknown(t *testing.T, ctx context.Context, db *dsorm.Client, w *wideUnknownModel) {
	t.Helper()
	type UnknownModel wideUnknownModel
	if err := db.Put(ctx, (*UnknownModel)(w)); err != nil {
		t.Fatalf("put wide: %v", err)
	}
}

// rawUnknown reads UnknownModel's stored blobs (encrypted ones excepted) as
// generic JSON.
func rawUnknown(t *testing.T, ctx context.Context, db *dsorm.Client, id int64) map[string]any {
	t.Helper()
	type UnknownModel struct {
		dsorm.Base
		ID      int64  `model:"id"`
		Items   string `datastore:"items,noindex"`
		Conf    string `datastore:"conf,noindex"`
		ByCode  string `datastore:"by_code,noindex"`
		ByRef   string `datastore:"by_ref,noindex"`
		Wrapped string `datastore:"wrapped,noindex"`
		Secret  string `datastore:"secret,noindex"`
	}
	m := &UnknownModel{ID: id}
	if err := db.Get(ctx, m); err != nil {
		t.Fatalf("raw get: %v", err)
	}
	out := map[string]any{}
	for name, s := range map[string]string{"items": m.Items, "conf": m.Conf, "by_code": m.ByCode,
		"by_ref": m.ByRef, "wrapped": m.Wrapped} {
		if s == "" {
			continue
		}
		if !json.Valid([]byte(s)) {
			t.Fatalf("stored %s is not valid JSON: %s", name, s)
		}
		var v any
		if err := json.Unmarshal([]byte(s), &v); err != nil {
			t.Fatal(err)
		}
		out[name] = v
	}
	return out
}

func getWideUnknown(t *testing.T, ctx context.Context, db *dsorm.Client, id int64) *wideUnknownModel {
	t.Helper()
	type UnknownModel wideUnknownModel
	m := &UnknownModel{ID: id}
	if err := db.Get(ctx, m); err != nil {
		t.Fatalf("get wide: %v", err)
	}
	return (*wideUnknownModel)(m)
}

func TestUnknownFields(t *testing.T) {
	runAllStores(t, testUnknownFields)
}

func testUnknownFields(t *testing.T, db *dsorm.Client) {
	ctx := context.Background()

	t.Run("ListItemsKeepTheirOwnKeys", func(t *testing.T) {
		id := time.Now().UnixNano()
		putWideUnknown(t, ctx, db, &wideUnknownModel{ID: id, Items: []wideItem{
			{ID: "a", Qty: 1, GiftNote: "for a", Meta: map[string]int{"x": 1}},
			{ID: "b", Qty: 2, GiftNote: "for b"},
			{ID: "c", Qty: 3, GiftNote: "for c", Old: "retired"},
		}})
		n := &UnknownModel{ID: id}
		if err := db.Get(ctx, n); err != nil {
			t.Fatalf("get narrow: %v", err)
		}
		if got := n.Items[0].Ext.Keys(); fmt.Sprint(got) != "[gift_note meta]" {
			t.Errorf("item a Ext.Keys() = %v, want [gift_note meta]", got)
		}
		if v, ok := n.Items[1].Ext.Get("gift_note"); !ok || string(v) != `"for b"` {
			t.Errorf(`item b Ext.Get("gift_note") = %s, %v`, v, ok)
		}
		if _, ok := n.Items[2].Ext.Get("old"); ok || fmt.Sprint(n.Items[2].Ext.Keys()) != "[gift_note]" {
			t.Errorf("item c Ext.Keys() = %v, want [gift_note]: the type drops \"old\"", n.Items[2].Ext.Keys())
		}
		// The older build reorders, deletes b, edits a and adds d.
		a, c := n.Items[0], n.Items[2]
		a.Qty = 10
		n.Items = []unkItem{c, a, {ID: "d", Qty: 4}}
		if err := db.Put(ctx, n); err != nil {
			t.Fatalf("put narrow: %v", err)
		}
		w := getWideUnknown(t, ctx, db, id)
		want := []wideItem{
			{ID: "c", Qty: 3, GiftNote: "for c"}, // "old" dropped by the item type's tag
			{ID: "a", Qty: 10, GiftNote: "for a", Meta: map[string]int{"x": 1}},
			{ID: "d", Qty: 4},
		}
		if fmt.Sprint(w.Items) != fmt.Sprint(want) {
			t.Errorf("items after narrow save =\n %+v\nwant\n %+v", w.Items, want)
		}
		rawUnknown(t, ctx, db, id) // valid JSON
	})

	t.Run("NestedStructsAtEveryLevel", func(t *testing.T) {
		id := time.Now().UnixNano()
		putWideUnknown(t, ctx, db, &wideUnknownModel{ID: id, Conf: &wideConf{
			Mode: "m", Top: "top-kept",
			Sub:  &wideSub{A: "a", New: "sub-kept"},
			List: []wideSub{{A: "l0", New: "l0-kept"}, {A: "l1"}},
		}})
		n := &UnknownModel{ID: id}
		if err := db.Get(ctx, n); err != nil {
			t.Fatal(err)
		}
		n.Conf.Mode = "m2"
		n.Conf.Sub.A = "a2"
		if err := db.Put(ctx, n); err != nil {
			t.Fatal(err)
		}
		w := getWideUnknown(t, ctx, db, id).Conf
		if w.Mode != "m2" || w.Top != "top-kept" || w.Sub.A != "a2" || w.Sub.New != "sub-kept" ||
			w.List[0].New != "l0-kept" || w.List[1].New != "" {
			t.Errorf("conf after narrow save = %+v sub=%+v list=%+v", w, w.Sub, w.List)
		}
		// The top-level keys live in Conf.Ext, not also on Base: written once.
		conf := rawUnknown(t, ctx, db, id)["conf"].(map[string]any)
		if len(conf) != 4 {
			t.Errorf("conf = %v, want mode, sub, list and top once each", conf)
		}
	})

	t.Run("MapValues", func(t *testing.T) {
		id := time.Now().UnixNano()
		putWideUnknown(t, ctx, db, &wideUnknownModel{ID: id,
			ByCode: map[string]wideItem{"usd": {ID: "usd", GiftNote: "by-code-kept"}},
			ByRef:  map[string]*wideItem{"eur": {ID: "eur", GiftNote: "by-ref-kept"}},
		})
		n := &UnknownModel{ID: id}
		if err := db.Get(ctx, n); err != nil {
			t.Fatal(err)
		}
		if err := db.Put(ctx, n); err != nil {
			t.Fatal(err)
		}
		w := getWideUnknown(t, ctx, db, id)
		if w.ByCode["usd"].GiftNote != "by-code-kept" || w.ByRef["eur"].GiftNote != "by-ref-kept" {
			t.Errorf("maps after narrow save: by_code=%+v by_ref=%+v", w.ByCode, w.ByRef["eur"])
		}
	})

	t.Run("EncryptedList", func(t *testing.T) {
		id := time.Now().UnixNano()
		putWideUnknown(t, ctx, db, &wideUnknownModel{ID: id, Secret: []wideItem{{ID: "s", GiftNote: "secret-kept"}}})
		n := &UnknownModel{ID: id}
		if err := db.Get(ctx, n); err != nil {
			t.Fatal(err)
		}
		n.Secret[0].Qty = 5
		if err := db.Put(ctx, n); err != nil {
			t.Fatal(err)
		}
		if w := getWideUnknown(t, ctx, db, id); len(w.Secret) != 1 || w.Secret[0].GiftNote != "secret-kept" || w.Secret[0].Qty != 5 {
			t.Errorf("secret after narrow save = %+v", w.Secret)
		}
	})

	t.Run("EmbeddedUnknown", func(t *testing.T) {
		id := time.Now().UnixNano()
		putWideUnknown(t, ctx, db, &wideUnknownModel{ID: id, Wrapped: map[string]string{"name": "n", "extra": "kept"}})
		n := &UnknownModel{ID: id}
		if err := db.Get(ctx, n); err != nil {
			t.Fatal(err)
		}
		n.Wrapped.Name = "n2"
		if err := db.Put(ctx, n); err != nil {
			t.Fatal(err)
		}
		if w := getWideUnknown(t, ctx, db, id).Wrapped; w["name"] != "n2" || w["extra"] != "kept" || len(w) != 2 {
			t.Errorf("wrapped after narrow save = %v", w)
		}
	})

	t.Run("CopiedUnknownNeverDuplicatesADeclaredKey", func(t *testing.T) {
		id := time.Now().UnixNano()
		// An Unknown loaded on a type that doesn't declare "qty" holds it.
		putWideUnknown(t, ctx, db, &wideUnknownModel{ID: id, Conf: &wideConf{Mode: "m", Sub: &wideSub{A: "a"}}})
		var ext dsorm.Unknown
		func() {
			type sub struct {
				Ext dsorm.Unknown `json:"-"`
			}
			type conf struct {
				Ext  dsorm.Unknown `json:"-"`
				Mode string        `json:"mode"`
			}
			type UnknownModel struct {
				dsorm.Base
				ID   int64 `model:"id"`
				Conf *conf `model:"conf,marshal" datastore:"-"`
			}
			m := &UnknownModel{ID: id}
			if err := db.Get(ctx, m); err != nil {
				t.Fatal(err)
			}
			ext = m.Conf.Ext // holds sub and list, which unkConf declares
		}()
		n := &UnknownModel{ID: id, Conf: &unkConf{Ext: ext, Mode: "fresh", Sub: &unkSub{A: "own"}}}
		if err := db.Put(ctx, n); err != nil {
			t.Fatal(err)
		}
		conf := rawUnknown(t, ctx, db, id)["conf"].(map[string]any)
		if sub, _ := conf["sub"].(map[string]any); sub["a"] != "own" {
			t.Errorf("conf = %v, want the struct's own sub, not the copied one", conf)
		}
	})

	t.Run("ClearedUnknownDropsKeys", func(t *testing.T) {
		id := time.Now().UnixNano()
		putWideUnknown(t, ctx, db, &wideUnknownModel{ID: id, Items: []wideItem{{ID: "a", GiftNote: "gone"}}})
		n := &UnknownModel{ID: id}
		if err := db.Get(ctx, n); err != nil {
			t.Fatal(err)
		}
		n.Items[0].Ext = dsorm.Unknown{}
		if err := db.Put(ctx, n); err != nil {
			t.Fatal(err)
		}
		if w := getWideUnknown(t, ctx, db, id); w.Items[0].GiftNote != "" {
			t.Errorf("item after clearing Ext = %+v", w.Items[0])
		}
	})

	t.Run("MisuseFailsGetAndPut", func(t *testing.T) {
		type noDashTag struct {
			Ext dsorm.Unknown
			A   string `json:"a"`
		}
		type UnknownMisuseModel struct {
			dsorm.Base
			ID    int64       `model:"id"`
			Items []noDashTag `model:"items,marshal" datastore:"-"`
		}
		id := time.Now().UnixNano()
		err := db.Put(ctx, &UnknownMisuseModel{ID: id, Items: []noDashTag{{A: "a"}}})
		if err == nil || !strings.Contains(err.Error(), `must be tagged json:"-"`) {
			t.Errorf("Put: err = %v", err)
		}
		func() {
			type UnknownMisuseModel struct {
				dsorm.Base
				ID    int64  `model:"id"`
				Items string `datastore:"items,noindex"`
			}
			if err := db.Put(ctx, &UnknownMisuseModel{ID: id, Items: `[{"a":"x"}]`}); err != nil {
				t.Fatal(err)
			}
		}()
		err = db.Get(ctx, &UnknownMisuseModel{ID: id})
		if err == nil || !strings.Contains(err.Error(), `must be tagged json:"-"`) {
			t.Errorf("Get: err = %v", err)
		}
	})
}
