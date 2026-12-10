package dsorm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
	"unicode"

	"github.com/altlimit/dsorm/internal/encryption"
)

// Unknown keys in marshaled struct fields
//
// A model:"x,marshal" (or encrypt) field is stored as one JSON property. When
// the field's type is a struct, another version of the model may store object
// keys this version's struct doesn't declare. json.Unmarshal ignores them, so
// without help a save would delete them. On save, the top-level keys of the
// JSON the entity was loaded with that this version doesn't declare are written
// back next to the struct's own keys.
//
// Only a struct (or pointer to struct) with the default JSON encoding takes
// part. A map keeps every key already; the elements of a slice can't be matched
// up by position; a type with its own MarshalJSON/UnmarshalJSON decides its own
// format. Keys nested deeper than the top level are not carried over.

var (
	jsonMarshalerType   = reflect.TypeOf((*json.Marshaler)(nil)).Elem()
	jsonUnmarshalerType = reflect.TypeOf((*json.Unmarshaler)(nil)).Elem()

	// blobKeysCache: reflect.Type → map[string]bool of lower-cased JSON keys,
	// or a nil map when the type doesn't take part.
	blobKeysCache sync.Map
)

// blobKnownKeys returns the lower-cased JSON object keys struct type t
// declares, or nil when t's values aren't merged (see above). encoding/json
// matches keys case-insensitively, so a stored key differing only in case is
// one the struct decodes, not an unknown one.
func blobKnownKeys(t reflect.Type) map[string]bool {
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	if v, ok := blobKeysCache.Load(t); ok {
		return v.(map[string]bool)
	}
	var keys map[string]bool
	if t.Kind() == reflect.Struct && !hasCustomJSON(t) {
		keys = map[string]bool{}
		collectJSONKeys(t, keys, map[reflect.Type]bool{})
	}
	blobKeysCache.Store(t, keys)
	return keys
}

func hasCustomJSON(t reflect.Type) bool {
	pt := reflect.PointerTo(t)
	return t.Implements(jsonMarshalerType) || pt.Implements(jsonMarshalerType) ||
		t.Implements(jsonUnmarshalerType) || pt.Implements(jsonUnmarshalerType)
}

// collectJSONKeys adds the object keys encoding/json uses for struct type t,
// following embedded structs whose fields it promotes.
func collectJSONKeys(t reflect.Type, keys map[string]bool, seen map[reflect.Type]bool) {
	if seen[t] {
		return
	}
	seen[t] = true
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, _, _ := strings.Cut(tag, ",")
		if !isValidJSONTag(name) {
			// encoding/json ignores an invalid tag name and uses the Go
			// field name, so that is the key the struct declares.
			name = ""
		}
		if f.Anonymous && name == "" {
			ft := f.Type
			if ft.Kind() == reflect.Ptr {
				ft = ft.Elem()
			}
			if ft.Kind() == reflect.Struct {
				collectJSONKeys(ft, keys, seen)
				continue
			}
		}
		if !f.IsExported() {
			continue
		}
		if name == "" {
			name = f.Name
		}
		keys[strings.ToLower(name)] = true
	}
}

// unknownBlobKeys returns the members of the stored JSON object for marshaled
// field fi that fi's type doesn't declare, rendered as `"k":v` pairs sorted by
// key and joined with commas, or nil when there are none. The stored JSON is
// the value e was loaded with (its initProps), so a model that was never
// loaded has none.
func unknownBlobKeys(ctx context.Context, e any, fi *fieldInfo, ft reflect.Type) ([]byte, error) {
	known := blobKnownKeys(ft)
	if known == nil {
		return nil, nil
	}
	m, ok := e.(modeler)
	if !ok {
		return nil, nil
	}
	var stored string
	found := false
	for _, p := range m.getInitProps() {
		if p.Name == fi.Name {
			stored, found = p.Value.(string)
			break
		}
	}
	if !found || stored == "" {
		return nil, nil
	}
	if fi.Encrypt {
		secret := encryptionSecret(ctx)
		if len(secret) == 0 {
			return nil, fmt.Errorf("dsorm: carrying unknown keys of %q: encryption key missing", fi.Name)
		}
		var err error
		if stored, err = encryption.Decrypt(secret, stored); err != nil {
			return nil, fmt.Errorf("dsorm: carrying unknown keys of %q: %w", fi.Name, err)
		}
	}
	// Cheap exit: anything other than an object (null, an array a type change
	// left behind) has no keys to carry.
	if s := strings.TrimSpace(stored); len(s) == 0 || s[0] != '{' {
		return nil, nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(stored), &obj); err != nil {
		return nil, fmt.Errorf("dsorm: carrying unknown keys of %q: %w", fi.Name, err)
	}
	var names []string
	for k := range obj {
		if !known[strings.ToLower(k)] {
			names = append(names, k)
		}
	}
	if len(names) == 0 {
		return nil, nil
	}
	sort.Strings(names)
	var buf bytes.Buffer
	for i, k := range names {
		if i > 0 {
			buf.WriteByte(',')
		}
		kb, err := json.Marshal(k)
		if err != nil {
			return nil, err
		}
		buf.Write(kb)
		buf.WriteByte(':')
		buf.Write(obj[k])
	}
	return buf.Bytes(), nil
}

// appendBlobKeys adds the `"k":v` pairs in carry to the JSON object marshaled.
// The keys are ones marshaled's type doesn't declare, so none is already there.
// The struct's own keys keep their order, and the carried ones follow.
func appendBlobKeys(marshaled, carry []byte) []byte {
	if len(carry) == 0 || len(marshaled) < 2 || marshaled[0] != '{' || marshaled[len(marshaled)-1] != '}' {
		return marshaled
	}
	out := make([]byte, 0, len(marshaled)+len(carry)+1)
	out = append(out, marshaled[:len(marshaled)-1]...)
	if len(marshaled) > 2 {
		out = append(out, ',')
	}
	out = append(out, carry...)
	return append(out, '}')
}

// encryptionSecret is the key for encrypt fields: the client's, else
// DATASTORE_ENCRYPTION_KEY.
func encryptionSecret(ctx context.Context) []byte {
	if k, ok := ctx.Value(encryptionKeyKey).([]byte); ok {
		return k
	}
	if s := os.Getenv("DATASTORE_ENCRYPTION_KEY"); s != "" {
		return []byte(s)
	}
	return nil
}

// isValidJSONTag mirrors encoding/json's check of a tag name: it falls back to
// the Go field name for a name that fails it.
func isValidJSONTag(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		switch {
		case strings.ContainsRune("!#$%&()*+-./:;<=>?@[]^_{|}~ ", c):
			// Punctuation encoding/json allows in a tag name.
		case !unicode.IsLetter(c) && !unicode.IsDigit(c):
			return false
		}
	}
	return true
}
