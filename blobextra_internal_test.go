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
	known := blobKnownKeys(reflect.TypeOf(conf{}))
	for k := range written {
		if !known[strings.ToLower(k)] {
			t.Errorf("encoding/json writes key %q, but blobKnownKeys = %v", k, known)
		}
	}
	if known["a'b"] {
		t.Errorf("blobKnownKeys has the invalid tag name a'b: %v", known)
	}
}
