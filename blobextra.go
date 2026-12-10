package dsorm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"unicode"
)

// Unknown keys in marshaled struct fields
//
// A model:"x,marshal" (or encrypt) field is stored as one JSON property. When
// the field's type is a struct, another version of the model may store object
// keys this version's struct doesn't declare. json.Unmarshal ignores them, so
// without help a save would delete them. Loading keeps the top-level members of
// the stored object whose keys this version doesn't declare, as raw bytes on
// Base; a save writes them back after the struct's own keys.
//
// The cost is a scan of the blob's top-level keys after json.Unmarshal, which
// allocates nothing when every key is declared; a save then only appends bytes.
//
// A struct type can name retired keys to remove instead (dsorm:"drop=..."), or
// opt out (dsorm:"nocarry"); see blobKnownKeys.
//
// Only a struct (or pointer to struct) with the default JSON encoding takes
// part. A map keeps every key already; the elements of a slice can't be matched
// up by position; a type with its own MarshalJSON/UnmarshalJSON decides its own
// format. Keys nested deeper than the top level are not carried over.

var (
	jsonMarshalerType   = reflect.TypeOf((*json.Marshaler)(nil)).Elem()
	jsonUnmarshalerType = reflect.TypeOf((*json.Unmarshaler)(nil)).Elem()

	// blobKeysCache: reflect.Type → blobKeysEntry.
	blobKeysCache sync.Map
)

// keySet is a set of JSON object keys, matched as encoding/json matches a key
// to a field: exactly, or else case-insensitively.
type keySet struct {
	exact map[string]bool
	names []string
}

func (s *keySet) add(name string) {
	if s.exact == nil {
		s.exact = map[string]bool{}
	}
	if !s.exact[name] {
		s.exact[name] = true
		s.names = append(s.names, name)
	}
}

// has reports whether the object key k (unquoted) matches a key in s. The
// exact lookup does not allocate; the case-insensitive fallback only runs for
// a key that is not an exact match.
func (s *keySet) has(k []byte) bool {
	if s.exact[string(k)] {
		return true
	}
	for _, n := range s.names {
		if bytes.EqualFold([]byte(n), k) {
			return true
		}
	}
	return false
}

// blobKeys says what happens to the top-level keys of a struct type's blobs.
type blobKeys struct {
	declared keySet // the struct's own keys, written from its fields
	drop     keySet // retired keys a dsorm:"drop=..." tag names: never carried
}

// carries reports whether a stored key k is carried over on save: one the
// struct neither declares nor drops.
func (bk *blobKeys) carries(k []byte) bool {
	return !bk.declared.has(k) && !bk.drop.has(k)
}

type blobKeysEntry struct {
	keys *blobKeys
	err  error
}

// blobKnownKeys returns what happens to the top-level keys of blobs of struct
// type t (or *t), or nil when nothing is carried over: t is not a struct, has
// its own JSON encoding, or opts out with dsorm:"nocarry". The error reports a
// malformed dsorm tag on t.
//
// A struct type configures its blobs with a dsorm tag on a blank field:
//
//	_ struct{} `dsorm:"drop=legacy_mode,old_flag"` // retired keys, removed on save
//	_ struct{} `dsorm:"nocarry"`                   // carry no undeclared key
func blobKnownKeys(t reflect.Type) (*blobKeys, error) {
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	if v, ok := blobKeysCache.Load(t); ok {
		e := v.(blobKeysEntry)
		return e.keys, e.err
	}
	var e blobKeysEntry
	if t.Kind() == reflect.Struct && !hasCustomJSON(t) {
		e.keys = &blobKeys{}
		var opts blobTagOpts
		collectJSONKeys(t, e.keys, &opts, map[reflect.Type]bool{})
		switch {
		case opts.err != nil:
			e = blobKeysEntry{err: fmt.Errorf("dsorm: %s: %w", t, opts.err)}
		case opts.nocarry && len(e.keys.drop.names) > 0:
			e = blobKeysEntry{err: fmt.Errorf("dsorm: %s: dsorm tags set both nocarry and drop; nocarry already drops every key the struct doesn't declare", t)}
		case opts.nocarry:
			e.keys = nil
		default:
			for _, n := range e.keys.drop.names {
				if e.keys.declared.has([]byte(n)) {
					e = blobKeysEntry{err: fmt.Errorf("dsorm: %s: dsorm tag drops %q, a key the struct declares", t, n)}
					break
				}
			}
		}
	}
	blobKeysCache.Store(t, e)
	return e.keys, e.err
}

func hasCustomJSON(t reflect.Type) bool {
	pt := reflect.PointerTo(t)
	return t.Implements(jsonMarshalerType) || pt.Implements(jsonMarshalerType) ||
		t.Implements(jsonUnmarshalerType) || pt.Implements(jsonUnmarshalerType)
}

// blobTagOpts collects the dsorm tags of a struct's blank fields.
type blobTagOpts struct {
	nocarry bool
	err     error
}

// parse reads a blank field's dsorm tag: "nocarry", or "drop=" followed
// by the comma-separated keys to drop.
func (o *blobTagOpts) parse(tag string, keys *blobKeys) {
	dropping := false
	for _, item := range strings.Split(tag, ",") {
		item = strings.TrimSpace(item)
		switch {
		case item == "nocarry":
			o.nocarry = true
			dropping = false
		case strings.HasPrefix(item, "drop="):
			dropping = true
			item = strings.TrimPrefix(item, "drop=")
			fallthrough
		case dropping && !strings.Contains(item, "="):
			if item == "" {
				o.err = fmt.Errorf("dsorm tag %q: empty key in drop list", tag)
				return
			}
			keys.drop.add(item)
		default:
			o.err = fmt.Errorf("dsorm tag %q: unknown option %q (want nocarry or drop=key,...)", tag, item)
			return
		}
	}
}

// collectJSONKeys adds the object keys encoding/json uses for struct type t,
// following embedded structs whose fields it promotes, and reads the dsorm tags
// of blank fields. Where encoding/json would hide a name (two fields with one
// name at the same depth), the name is still added: a name added in excess
// only means a key is not carried over, never that it is written twice.
func collectJSONKeys(t reflect.Type, keys *blobKeys, opts *blobTagOpts, seen map[reflect.Type]bool) {
	if seen[t] {
		return
	}
	seen[t] = true
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if f.Name == "_" {
			if tag, ok := f.Tag.Lookup("dsorm"); ok && opts.err == nil {
				opts.parse(tag, keys)
			}
			continue
		}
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
				collectJSONKeys(ft, keys, opts, seen)
				continue
			}
		}
		if !f.IsExported() {
			continue
		}
		if name == "" {
			name = f.Name
		}
		keys.declared.add(name)
	}
}

// unknownBlobMembers returns the members of the stored JSON object raw whose
// keys known carries (neither declared nor dropped), as `"k":v` pairs in stored order joined with
// commas (ready for appendBlobKeys), or nil when there are none or raw is not
// an object. raw must be valid JSON: call it after json.Unmarshal accepted raw.
//
// It walks only the top level, skipping over values without decoding them, so
// a blob whose keys are all declared costs one pass and no allocation.
func unknownBlobMembers(raw []byte, known *blobKeys) []byte {
	i := skipJSONSpace(raw, 0)
	if i >= len(raw) || raw[i] != '{' {
		return nil
	}
	i++
	var carry []byte
	for {
		i = skipJSONSpace(raw, i)
		if i >= len(raw) || raw[i] == '}' {
			return carry
		}
		if raw[i] == ',' {
			i = skipJSONSpace(raw, i+1)
		}
		start := i
		keyEnd := skipJSONString(raw, i) // just past the closing quote
		key := raw[i+1 : keyEnd-1]
		i = skipJSONSpace(raw, keyEnd)
		i = skipJSONSpace(raw, i+1) // past ':'
		end := skipJSONValue(raw, i)
		if known.carries(unquoteJSONKey(key)) {
			if carry != nil {
				carry = append(carry, ',')
			}
			carry = append(carry, raw[start:keyEnd]...)
			carry = append(carry, ':')
			carry = append(carry, raw[i:end]...)
		}
		i = end
	}
}

// unquoteJSONKey returns a key's text with escapes resolved. A key without a
// backslash (every key encoding/json writes for a Go field name) is returned
// as is, without allocating.
func unquoteJSONKey(key []byte) []byte {
	if bytes.IndexByte(key, '\\') < 0 {
		return key
	}
	var s string
	if err := json.Unmarshal(append(append([]byte{'"'}, key...), '"'), &s); err != nil {
		return key
	}
	return []byte(s)
}

func skipJSONSpace(raw []byte, i int) int {
	for i < len(raw) {
		switch raw[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

// skipJSONString returns the index just past the string starting at raw[i],
// which is its opening quote.
func skipJSONString(raw []byte, i int) int {
	for i++; i < len(raw); i++ {
		switch raw[i] {
		case '\\':
			i++
		case '"':
			return i + 1
		}
	}
	return i
}

// skipJSONValue returns the index just past the value starting at raw[i].
func skipJSONValue(raw []byte, i int) int {
	if i >= len(raw) {
		return i
	}
	switch raw[i] {
	case '"':
		return skipJSONString(raw, i)
	case '{', '[':
		depth := 0
		for i < len(raw) {
			switch raw[i] {
			case '"':
				i = skipJSONString(raw, i)
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1
				}
			}
			i++
		}
		return i
	default: // number, true, false, null
		for i < len(raw) {
			switch raw[i] {
			case ',', '}', ']', ' ', '\t', '\n', '\r':
				return i
			}
			i++
		}
		return i
	}
}

// setBlobCarry stores, per marshal property name, the unknown top-level
// members loadModel found in that property's blob, rendered for appendBlobKeys.
func (b *Base) setBlobCarry(carry map[string][]byte) {
	b.blobCarry = carry
}

func (b *Base) getBlobCarry() map[string][]byte {
	return b.blobCarry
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
