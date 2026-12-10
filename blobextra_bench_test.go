package dsorm

import (
	"context"
	"testing"

	"cloud.google.com/go/datastore"
)

// Settings blobs shaped like an app's per-tenant config: several struct-typed
// marshal fields, some encrypted, plus a list and a map that don't take part.

type benchConf struct {
	Enabled  bool              `json:"enabled"`
	Mode     string            `json:"mode,omitempty"`
	Limit    int               `json:"limit,omitempty"`
	Rate     float64           `json:"rate,omitempty"`
	Name     string            `json:"name,omitempty"`
	URL      string            `json:"url,omitempty"`
	Tags     []string          `json:"tags,omitempty"`
	Labels   map[string]string `json:"labels,omitempty"`
	Fallback string            `json:"fallback,omitempty"`
	Note     string            `json:"note,omitempty"`
}

type benchConfWide struct {
	benchConf
	NewFlag bool           `json:"new_flag,omitempty"`
	NewObj  map[string]int `json:"new_obj,omitempty"`
}

type benchModel struct {
	Base
	ID    int64             `model:"id"`
	Name  string            `datastore:"name"`
	A     *benchConf        `model:"a,marshal" datastore:"-"`
	B     *benchConf        `model:"b,marshal" datastore:"-"`
	C     *benchConf        `model:"c,marshal" datastore:"-"`
	D     *benchConf        `model:"d,marshal" datastore:"-"`
	S1    *benchConf        `model:"s1,encrypt" datastore:"-"`
	S2    *benchConf        `model:"s2,encrypt" datastore:"-"`
	Items []benchConf       `model:"items,marshal" datastore:"-"`
	Map   map[string]string `model:"map,marshal" datastore:"-"`
}

type benchModelWide struct {
	Base
	ID    int64             `model:"id"`
	Name  string            `datastore:"name"`
	A     *benchConfWide    `model:"a,marshal" datastore:"-"`
	B     *benchConfWide    `model:"b,marshal" datastore:"-"`
	C     *benchConfWide    `model:"c,marshal" datastore:"-"`
	D     *benchConfWide    `model:"d,marshal" datastore:"-"`
	S1    *benchConfWide    `model:"s1,encrypt" datastore:"-"`
	S2    *benchConfWide    `model:"s2,encrypt" datastore:"-"`
	Items []benchConf       `model:"items,marshal" datastore:"-"`
	Map   map[string]string `model:"map,marshal" datastore:"-"`
}

func benchConfValue() benchConf {
	return benchConf{Enabled: true, Mode: "auto", Limit: 50, Rate: 0.25, Name: "standard",
		URL: "https://example.com/hook", Tags: []string{"a", "b", "c"},
		Labels: map[string]string{"x": "1", "y": "2"}, Fallback: "none", Note: "configured"}
}

// benchProps returns stored properties: written by the narrow model, or by the
// wide one so every struct blob carries two keys the narrow model lacks.
func benchProps(b *testing.B, ctx context.Context, wide bool) []datastore.Property {
	b.Helper()
	var e any
	if wide {
		c := benchConfWide{benchConf: benchConfValue(), NewFlag: true, NewObj: map[string]int{"k": 1}}
		cp := func() *benchConfWide { x := c; return &x }
		e = &benchModelWide{ID: 1, Name: "n", A: cp(), B: cp(), C: cp(), D: cp(), S1: cp(), S2: cp(),
			Items: []benchConf{benchConfValue(), benchConfValue()}, Map: map[string]string{"k": "v"}}
	} else {
		c := benchConfValue()
		cp := func() *benchConf { x := c; return &x }
		e = &benchModel{ID: 1, Name: "n", A: cp(), B: cp(), C: cp(), D: cp(), S1: cp(), S2: cp(),
			Items: []benchConf{benchConfValue(), benchConfValue()}, Map: map[string]string{"k": "v"}}
	}
	if err := initModel(ctx, e); err != nil {
		b.Fatal(err)
	}
	ps, err := snapshotProps(ctx, e)
	if err != nil {
		b.Fatal(err)
	}
	return ps
}

// BenchmarkBlobLoadSave is a Get followed by a Put of the same entity at the
// model layer: loadModel, then saveModel and the markPersisted snapshot.
func BenchmarkBlobLoadSave(b *testing.B) {
	ctx := context.WithValue(context.Background(), encryptionKeyKey, []byte("0123456789abcdef0123456789abcdef"))
	for _, tc := range []struct {
		name string
		wide bool
	}{{"NoUnknownKeys", false}, {"UnknownKeys", true}} {
		b.Run(tc.name, func(b *testing.B) {
			ps := benchProps(b, ctx, tc.wide)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				m := &benchModel{}
				if err := initModel(ctx, m); err != nil {
					b.Fatal(err)
				}
				if err := loadModel(ctx, m, ps); err != nil {
					b.Fatal(err)
				}
				m.A.Limit++
				if _, err := saveModel(ctx, m); err != nil {
					b.Fatal(err)
				}
				if err := markPersisted(ctx, m); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkBlobLoad is a Get alone: the cost the carry-over adds to reads.
func BenchmarkBlobLoad(b *testing.B) {
	ctx := context.WithValue(context.Background(), encryptionKeyKey, []byte("0123456789abcdef0123456789abcdef"))
	for _, tc := range []struct {
		name string
		wide bool
	}{{"NoUnknownKeys", false}, {"UnknownKeys", true}} {
		b.Run(tc.name, func(b *testing.B) {
			ps := benchProps(b, ctx, tc.wide)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				m := &benchModel{}
				if err := initModel(ctx, m); err != nil {
					b.Fatal(err)
				}
				if err := loadModel(ctx, m, ps); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
