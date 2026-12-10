package dsorm

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

// A json tag whose name encoding/json rejects makes it use the Go field name.
// That name is a key the struct declares: were it counted as unknown, a save
// would carry the stored copy next to the struct's own and write it twice.
func TestBlobKnownKeysInvalidTagName(t *testing.T) {
	type conf struct {
		Odd   string `json:"a'b"`
		Good  string `json:"good"`
		Plain string
	}
	b, err := json.Marshal(conf{Odd: "x"})
	if err != nil {
		t.Fatal(err)
	}
	var written map[string]any
	if err := json.Unmarshal(b, &written); err != nil {
		t.Fatal(err)
	}
	known, err := blobKnownKeys(reflect.TypeOf(conf{}))
	if err != nil {
		t.Fatal(err)
	}
	for k := range written {
		if !known.declared.has([]byte(k)) {
			t.Errorf("encoding/json writes key %q, but blobKnownKeys = %v", k, known.declared.names)
		}
	}
	if known.declared.has([]byte("a'b")) {
		t.Errorf("blobKnownKeys has the invalid tag name a'b: %v", known.declared.names)
	}
}

// refUnknownMembers is the slow reference for unknownBlobMembers: decode the
// object with encoding/json, keep the members whose keys conf doesn't
// declare.
func refUnknownMembers(raw []byte, known *blobKeys) map[string]string {
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil || obj == nil {
		return nil
	}
	out := map[string]string{}
	for k, v := range obj {
		if known.carries([]byte(k)) {
			out[k] = string(v)
		}
	}
	return out
}

func carryAsMap(t testing.TB, carry []byte) map[string]string {
	t.Helper()
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(append(append([]byte{'{'}, carry...), '}'), &obj); err != nil {
		t.Fatalf("carry %q is not a valid member list: %v", carry, err)
	}
	out := map[string]string{}
	for k, v := range obj {
		out[k] = string(v)
	}
	return out
}

type scanConf struct {
	_       struct{} `dsorm:"drop=retired, Old_Key"`
	Name    string   `json:"name"`
	Enabled bool     `json:"enabled"`
	NoTag   int
}

func checkUnknownMembers(t testing.TB, raw []byte) {
	t.Helper()
	known, _ := blobKnownKeys(reflect.TypeOf(scanConf{}))
	got := unknownBlobMembers(raw, known)
	want := refUnknownMembers(raw, known)
	if len(want) == 0 {
		if got != nil {
			t.Errorf("unknownBlobMembers(%s) = %s, want none", raw, got)
		}
		return
	}
	gotMap := carryAsMap(t, got)
	if !reflect.DeepEqual(gotMap, want) {
		t.Errorf("unknownBlobMembers(%s) = %v, want %v", raw, gotMap, want)
	}
}

var unknownMembersCases = []string{
	`{}`, ` { } `, `null`, `[1,2]`, `"str"`, `12`,
	`{"name":"a","enabled":true,"NoTag":1}`,
	`{"NAME":"a","Enabled":true,"notag":2}`,
	`{"new":1}`,
	`{"name":"x","new":{"a":[1,{"b":"}"}],"c":"]"},"enabled":false}`,
	"{\n\t\"new\" : \"a\\\"b}\" ,\r\n \"name\":\"n\" }",
	`{"new":1,"name":"escaped declared key"}`,
	`{"a\\b":[],"c\"d":{},"e":-1.5e+10,"f":null,"g":true,"h":false}`,
	`{"emoji":"😀","ünï":"ü"}`,
	`{"name":"a","name":"dup"}`,
	`{"retired":1,"OLD_KEY":2,"old_key":3,"new":4}`,
}

func TestUnknownBlobMembers(t *testing.T) {
	for _, c := range unknownMembersCases {
		checkUnknownMembers(t, []byte(c))
	}
}

func FuzzUnknownBlobMembers(f *testing.F) {
	for _, c := range unknownMembersCases {
		f.Add([]byte(c))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		if !json.Valid(raw) {
			return // unknownBlobMembers only sees JSON json.Unmarshal took
		}
		checkUnknownMembers(t, raw)
	})
}

// A blob whose keys are all declared is scanned without allocating.
func TestUnknownBlobMembersNoAlloc(t *testing.T) {
	known, _ := blobKnownKeys(reflect.TypeOf(scanConf{}))
	raw := []byte(`{"name":"a b {c}","enabled":true,"NoTag":[1,2,{"x":"y"}]}`)
	if n := testing.AllocsPerRun(100, func() { unknownBlobMembers(raw, known) }); n != 0 {
		t.Errorf("unknownBlobMembers allocated %v times for a blob with only declared keys", n)
	}
}

func TestBlobTagErrors(t *testing.T) {
	type unknownOpt struct {
		_ struct{} `dsorm:"dorp=x"`
		A string   `json:"a"`
	}
	type emptyKey struct {
		_ struct{} `dsorm:"drop=x,,y"`
		A string   `json:"a"`
	}
	type dropsDeclared struct {
		_ struct{} `dsorm:"drop=old,A"`
		A string   `json:"a"`
	}
	type both struct {
		_ struct{} `dsorm:"nocarry"`
		_ struct{} `dsorm:"drop=old"`
		A string   `json:"a"`
	}
	for _, tc := range []struct {
		typ  reflect.Type
		want string
	}{
		{reflect.TypeOf(unknownOpt{}), `unknown option "dorp=x"`},
		{reflect.TypeOf(emptyKey{}), "empty key"},
		{reflect.TypeOf(dropsDeclared{}), `drops "A", a key the struct declares`},
		{reflect.TypeOf(both{}), "both nocarry and drop"},
	} {
		_, err := blobKnownKeys(tc.typ)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want it to contain %q", tc.typ, err, tc.want)
		}
	}

	type nocarry struct {
		_ struct{} `dsorm:"nocarry"`
		A string   `json:"a"`
	}
	if k, err := blobKnownKeys(reflect.TypeOf(&nocarry{})); k != nil || err != nil {
		t.Errorf("nocarry: keys = %v, err = %v; want nil, nil (nothing carried)", k, err)
	}
}
