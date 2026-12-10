package dsorm

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestUnknownPlanErrors(t *testing.T) {
	type unexported struct {
		ext Unknown `json:"-"` //nolint:unused
		A   string  `json:"a"`
	}
	type two struct {
		E1 Unknown `json:"-"`
		E2 Unknown `json:"-"`
	}
	type inner struct {
		Ext Unknown `json:"-"`
	}
	type viaPtr struct {
		*inner
		A string `json:"a"`
	}
	type nocarry struct {
		_   struct{} `dsorm:"nocarry"`
		Ext Unknown  `json:"-"`
	}
	type deep struct {
		List []two `json:"list"` // the error is reported for the outer type too
	}
	for _, tc := range []struct {
		typ  reflect.Type
		want string
	}{
		{reflect.TypeOf(unexported{}), "must be exported"},
		{reflect.TypeOf(two{}), "more than one dsorm.Unknown field"},
		{reflect.TypeOf(viaPtr{}), "embedded pointer"},
		{reflect.TypeOf(nocarry{}), "contradict"},
		{reflect.TypeOf(&deep{}), "more than one dsorm.Unknown field"},
	} {
		err := checkBlobType(tc.typ)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want it to contain %q", tc.typ, err, tc.want)
		}
	}
}

type fuzzLeaf struct {
	_   struct{} `dsorm:"drop=gone"`
	Ext Unknown  `json:"-"`
	A   string   `json:"a"`
	N   int      `json:"n"`
}

type fuzzRoot struct {
	Ext   Unknown              `json:"-"`
	Leaf  *fuzzLeaf            `json:"leaf"`
	List  []fuzzLeaf           `json:"list"`
	Map   map[string]fuzzLeaf  `json:"map"`
	PMap  map[string]*fuzzLeaf `json:"pmap"`
	Plain string               `json:"plain"`
}

// roundTrip does what a load followed by a save does to a blob of type
// fuzzRoot: decode, find the unknown keys, marshal, write them back.
func roundTrip(t *testing.T, raw []byte) ([]byte, bool) {
	t.Helper()
	v := new(fuzzRoot)
	if json.Unmarshal(raw, v) != nil {
		return nil, false
	}
	loadUnknowns(raw, reflect.ValueOf(v))
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	out := spliceUnknowns(nil, b, reflect.ValueOf(v))
	if !json.Valid(out) {
		t.Fatalf("spliced output is not valid JSON:\n in  %s\n out %s", raw, out)
	}
	return out, true
}

var unknownRoundTripSeeds = []string{
	`{}`, `null`,
	`{"plain":"p","x":1,"leaf":{"a":"a","y":[1,{"z":"}"}],"gone":1},"list":[{"a":"0","q":true},{"n":2}],"map":{"k":{"a":"m","r":null}},"pmap":{"p":{"s":"t"},"nil":null}}`,
	"{ \"leaf\" : { \"a\" : \"spaced\" , \"extra\" : [ 1 , 2 ] } , \"top\" : { } }",
	`{"LEAF":{"A":"case","Extra":1},"List":[{"A":"x"}]}`,
	`{"list":[{"a":"\"quoted\" \\ é","k\"ey":"v"}]}`,
}

func TestUnknownRoundTrip(t *testing.T) {
	for _, s := range unknownRoundTripSeeds {
		out, ok := roundTrip(t, []byte(s))
		if !ok {
			continue
		}
		again, _ := roundTrip(t, out)
		if string(again) != string(out) {
			t.Errorf("not a fixed point:\n first  %s\n second %s", out, again)
		}
	}
	// The undeclared keys all survive, at every level, and "gone" doesn't.
	out, _ := roundTrip(t, []byte(unknownRoundTripSeeds[2]))
	for _, want := range []string{`"x":1`, `"y":[1,{"z":"}"}]`, `"q":true`, `"r":null`, `"s":"t"`} {
		if !strings.Contains(string(out), want) {
			t.Errorf("round trip lost %s: %s", want, out)
		}
	}
	if strings.Contains(string(out), `"gone"`) {
		t.Errorf("round trip kept the dropped key: %s", out)
	}
}

func FuzzUnknownRoundTrip(f *testing.F) {
	for _, s := range unknownRoundTripSeeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		out, ok := roundTrip(t, raw)
		if !ok {
			return
		}
		again, _ := roundTrip(t, out)
		if string(again) != string(out) {
			t.Errorf("not a fixed point:\n in     %s\n first  %s\n second %s", raw, out, again)
		}
	})
}

// A struct holding an Unknown stays comparable, so existing == on it compiles.
func TestUnknownComparable(t *testing.T) {
	type item struct {
		Ext Unknown `json:"-"`
		A   string  `json:"a"`
	}
	a, b := item{A: "x"}, item{A: "x"}
	if a != b {
		t.Error("equal items compare unequal")
	}
	b.Ext = Unknown{members: `"k":1`}
	if a == b {
		t.Error("items with different unknown keys compare equal")
	}
}
