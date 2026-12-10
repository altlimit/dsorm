package dsorm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync"
)

// Unknown holds the members of a JSON object that its struct's type doesn't
// declare, so that a blob written by another version of the type keeps them.
//
// Give a struct stored in a model:"x,marshal" (or encrypt) blob an exported
// Unknown field tagged json:"-":
//
//	type LineItem struct {
//		Ext       dsorm.Unknown `json:"-"`
//		ProductID int64         `json:"product_id"`
//	}
//
// Loading fills it with the item's undeclared keys, at any depth: in a nested
// struct, a slice or array element, or a map[string] value. Saving writes them
// back into that struct's object. The keys travel with the Go value, so an
// item that is reordered, kept or deleted keeps or loses its own keys, and a
// new item has none. Copy the field to carry keys into a value built afresh.
//
// Keys the struct declares, or retires with dsorm:"drop=...", are never
// written from an Unknown, so a value copied from another type can't write a
// key twice. Set the field to Unknown{} to discard the keys.
//
// Unknown is comparable, so a struct holding one still works with ==: two
// values are equal when their unknown keys are too.
type Unknown struct {
	members string // `"k":v` pairs joined with commas, as stored
}

var unknownType = reflect.TypeOf(Unknown{})

// IsZero reports whether u holds no keys.
func (u Unknown) IsZero() bool { return len(u.members) == 0 }

// Keys returns the keys u holds, in stored order.
func (u Unknown) Keys() []string {
	var keys []string
	forEachMember(u.object(), func(_, key, _ []byte) bool {
		keys = append(keys, string(key))
		return true
	})
	return keys
}

// Get returns the raw JSON value u holds for key, and whether there is one.
func (u Unknown) Get(key string) (json.RawMessage, bool) {
	var val json.RawMessage
	found := false
	forEachMember(u.object(), func(_, k, v []byte) bool {
		if string(k) == key {
			val, found = append(json.RawMessage(nil), v...), true
		}
		return true // the last of duplicate keys wins, as in encoding/json
	})
	return val, found
}

func (u Unknown) object() []byte {
	if len(u.members) == 0 {
		return nil
	}
	b := make([]byte, 0, len(u.members)+2)
	return append(append(append(b, '{'), u.members...), '}')
}

// blobPlan is how unknown keys are found in, and written back to, the JSON
// objects of one struct type.
type blobPlan struct {
	keys     *blobKeys        // declared and dropped keys; nil for nocarry
	unknown  []int            // index path of the Unknown field, nil if none
	children map[string]child // JSON key → field whose value holds an Unknown somewhere
	names    []string         // children's keys, for the case-insensitive fallback
}

type child struct {
	index []int
	typ   reflect.Type
}

// child returns the field the object key k decodes into, if its value needs a
// walk: an exact match, or else a case-insensitive one, as encoding/json does.
func (p *blobPlan) child(k []byte) (child, bool) {
	if c, ok := p.children[string(k)]; ok {
		return c, true
	}
	for _, n := range p.names {
		if bytes.EqualFold([]byte(n), k) {
			return p.children[n], true
		}
	}
	return child{}, false
}

type blobPlanEntry struct {
	plan *blobPlan
	err  error
}

var (
	blobPlanCache  sync.Map // reflect.Type (struct) → blobPlanEntry
	needsWalkCache sync.Map // reflect.Type → bool
	blobCheckCache sync.Map // reflect.Type → error (nil stored as blobCheckOK)
)

type blobCheckOKType struct{}

var blobCheckOK = blobCheckOKType{}

// blobPlanFor returns the plan for struct type t, which has the default JSON
// encoding.
func blobPlanFor(t reflect.Type) (*blobPlan, error) {
	if v, ok := blobPlanCache.Load(t); ok {
		e := v.(blobPlanEntry)
		return e.plan, e.err
	}
	p, err := buildBlobPlan(t)
	blobPlanCache.Store(t, blobPlanEntry{p, err})
	return p, err
}

func buildBlobPlan(t reflect.Type) (*blobPlan, error) {
	keys, err := blobKnownKeys(t)
	if err != nil {
		return nil, err
	}
	p := &blobPlan{keys: keys, children: map[string]child{}}
	depths := map[string]int{}
	var walk func(t reflect.Type, prefix []int, depth int, viaPtr bool, seen map[reflect.Type]bool) error
	walk = func(t reflect.Type, prefix []int, depth int, viaPtr bool, seen map[reflect.Type]bool) error {
		if seen[t] {
			return nil
		}
		seen[t] = true
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			index := append(append([]int(nil), prefix...), i)
			if f.Type == unknownType {
				switch {
				case f.Tag.Get("json") != "-":
					return fmt.Errorf("dsorm: %s.%s: a dsorm.Unknown field must be tagged json:\"-\"", t, f.Name)
				case !f.IsExported():
					return fmt.Errorf("dsorm: %s.%s: a dsorm.Unknown field must be exported", t, f.Name)
				case viaPtr:
					return fmt.Errorf("dsorm: %s.%s: a dsorm.Unknown field can't be reached through an embedded pointer; put it on the outer struct", t, f.Name)
				case p.unknown != nil:
					return fmt.Errorf("dsorm: %s: more than one dsorm.Unknown field", t)
				}
				p.unknown = index
				continue
			}
			tag := f.Tag.Get("json")
			if tag == "-" || f.Name == "_" {
				continue
			}
			name, _, _ := strings.Cut(tag, ",")
			if !isValidJSONTag(name) {
				name = ""
			}
			if f.Anonymous && name == "" {
				ft, ptr := f.Type, false
				if ft.Kind() == reflect.Ptr {
					ft, ptr = ft.Elem(), true
				}
				if ft.Kind() == reflect.Struct {
					if err := walk(ft, index, depth+1, viaPtr || ptr, seen); err != nil {
						return err
					}
					continue
				}
			}
			if !f.IsExported() {
				continue
			}
			if name == "" {
				name = f.Name
			}
			if !needsWalk(f.Type) {
				continue
			}
			// encoding/json gives a name to its shallowest field.
			if d, ok := depths[name]; ok && d <= depth {
				continue
			}
			if _, ok := depths[name]; !ok {
				p.names = append(p.names, name)
			}
			depths[name] = depth
			p.children[name] = child{index: index, typ: f.Type}
		}
		return nil
	}
	if err := walk(t, nil, 0, false, map[reflect.Type]bool{}); err != nil {
		return nil, err
	}
	if p.unknown != nil && keys == nil {
		return nil, fmt.Errorf("dsorm: %s: a dsorm.Unknown field and dsorm:\"nocarry\" contradict each other", t)
	}
	return p, nil
}

// needsWalk reports whether a value of type t can hold a dsorm.Unknown that
// encoding/json reaches: t is, or leads through pointers, slices, arrays,
// map[string] values and struct fields to, a struct with an Unknown field.
func needsWalk(t reflect.Type) bool {
	if v, ok := needsWalkCache.Load(t); ok {
		return v.(bool)
	}
	r := reachesUnknown(t, map[reflect.Type]bool{})
	needsWalkCache.Store(t, r)
	return r
}

func reachesUnknown(t reflect.Type, seen map[reflect.Type]bool) bool {
	switch t.Kind() {
	case reflect.Ptr:
		return reachesUnknown(t.Elem(), seen)
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return false // []byte is a base64 string
		}
		return reachesUnknown(t.Elem(), seen)
	case reflect.Array:
		return reachesUnknown(t.Elem(), seen)
	case reflect.Map:
		return t.Key().Kind() == reflect.String && reachesUnknown(t.Elem(), seen)
	case reflect.Struct:
		if t == unknownType || hasCustomJSON(t) || seen[t] {
			return false
		}
		seen[t] = true
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if f.Type == unknownType {
				return true
			}
			if f.Tag.Get("json") == "-" {
				continue
			}
			if reachesUnknown(f.Type, seen) {
				return true
			}
		}
	}
	return false
}

// checkBlobType returns the error of a malformed dsorm tag or Unknown field
// on any struct type a value of type t reaches, so a mistake fails Get and Put
// rather than being ignored.
func checkBlobType(t reflect.Type) error {
	if v, ok := blobCheckCache.Load(t); ok {
		if err, isErr := v.(error); isErr {
			return err
		}
		return nil
	}
	err := checkBlobTypes(t, map[reflect.Type]bool{})
	if err != nil {
		blobCheckCache.Store(t, err)
	} else {
		blobCheckCache.Store(t, blobCheckOK)
	}
	return err
}

func checkBlobTypes(t reflect.Type, seen map[reflect.Type]bool) error {
	switch t.Kind() {
	case reflect.Ptr, reflect.Slice, reflect.Array:
		return checkBlobTypes(t.Elem(), seen)
	case reflect.Map:
		return checkBlobTypes(t.Elem(), seen)
	case reflect.Struct:
		if t == unknownType || hasCustomJSON(t) || seen[t] {
			return nil
		}
		seen[t] = true
		if _, err := blobKnownKeys(t); err != nil {
			return err
		}
		if needsWalk(t) {
			if _, err := blobPlanFor(t); err != nil {
				return err
			}
		}
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if f.Tag.Get("json") == "-" || f.Type == unknownType {
				continue
			}
			if err := checkBlobTypes(f.Type, seen); err != nil {
				return err
			}
		}
	}
	return nil
}

// fieldByIndex is v.FieldByIndex that returns the zero Value instead of
// panicking at a nil embedded pointer.
func fieldByIndex(v reflect.Value, index []int) reflect.Value {
	for i, x := range index {
		if i > 0 && v.Kind() == reflect.Ptr {
			if v.IsNil() {
				return reflect.Value{}
			}
			v = v.Elem()
		}
		v = v.Field(x)
	}
	return v
}

// loadUnknowns fills the Unknown fields of v, just decoded from the JSON
// value raw, with the members their structs don't declare.
func loadUnknowns(raw []byte, v reflect.Value) {
	if !needsWalk(v.Type()) {
		return
	}
	switch v.Kind() {
	case reflect.Ptr:
		if !v.IsNil() {
			loadUnknowns(raw, v.Elem())
		}
	case reflect.Struct:
		p, err := blobPlanFor(v.Type())
		if err != nil {
			return // checkBlobType reported it before the walk
		}
		var members []byte
		forEachMember(raw, func(member, key, val []byte) bool {
			if p.unknown != nil && p.keys.carries(key) {
				if members != nil {
					members = append(members, ',')
				}
				members = append(members, member...)
			}
			if c, ok := p.child(key); ok {
				if fv := fieldByIndex(v, c.index); fv.IsValid() {
					loadUnknowns(val, fv)
				}
			}
			return true
		})
		if p.unknown != nil {
			if f := v.FieldByIndex(p.unknown); members != nil || f.Field(0).Len() > 0 {
				f.Set(reflect.ValueOf(Unknown{members: string(members)}))
			}
		}
	case reflect.Slice, reflect.Array:
		forEachElem(raw, func(i int, val []byte) bool {
			if i < v.Len() {
				loadUnknowns(val, v.Index(i))
			}
			return true
		})
	case reflect.Map:
		if v.IsNil() {
			return
		}
		et := v.Type().Elem()
		forEachMember(raw, func(_, key, val []byte) bool {
			mk := reflect.ValueOf(string(key)).Convert(v.Type().Key())
			mv := v.MapIndex(mk)
			if !mv.IsValid() {
				return true
			}
			if et.Kind() == reflect.Ptr {
				loadUnknowns(val, mv)
				return true
			}
			cp := reflect.New(et).Elem() // map values aren't addressable
			cp.Set(mv)
			loadUnknowns(val, cp)
			v.SetMapIndex(mk, cp)
			return true
		})
	}
}

// hasUnknowns reports whether any Unknown field in v holds keys.
func hasUnknowns(v reflect.Value) bool {
	if !v.IsValid() || !needsWalk(v.Type()) {
		return false
	}
	switch v.Kind() {
	case reflect.Ptr:
		return !v.IsNil() && hasUnknowns(v.Elem())
	case reflect.Struct:
		p, err := blobPlanFor(v.Type())
		if err != nil {
			return false
		}
		if p.unknown != nil && v.FieldByIndex(p.unknown).Field(0).Len() > 0 { // Unknown.members
			return true
		}
		for _, c := range p.children {
			if hasUnknowns(fieldByIndex(v, c.index)) {
				return true
			}
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			if hasUnknowns(v.Index(i)) {
				return true
			}
		}
	case reflect.Map:
		it := v.MapRange()
		for it.Next() {
			if hasUnknowns(it.Value()) {
				return true
			}
		}
	}
	return false
}

// spliceUnknowns appends to w the JSON value raw, which json.Marshal produced
// from v, with the keys of v's Unknown fields written into their objects.
func spliceUnknowns(w, raw []byte, v reflect.Value) []byte {
	if !v.IsValid() || !needsWalk(v.Type()) {
		return append(w, raw...)
	}
	switch v.Kind() {
	case reflect.Ptr:
		if v.IsNil() {
			return append(w, raw...)
		}
		return spliceUnknowns(w, raw, v.Elem())
	case reflect.Struct:
		p, err := blobPlanFor(v.Type())
		if err != nil || len(raw) == 0 || raw[0] != '{' {
			return append(w, raw...)
		}
		w = append(w, '{')
		n := 0
		forEachMember(raw, func(member, key, val []byte) bool {
			if n > 0 {
				w = append(w, ',')
			}
			n++
			c, ok := p.child(key)
			if !ok {
				return appendTrue(&w, member)
			}
			fv := fieldByIndex(v, c.index)
			w = append(w, member[:len(member)-len(val)]...) // `"key":`
			w = spliceUnknowns(w, val, fv)
			return true
		})
		if p.unknown != nil {
			u := v.FieldByIndex(p.unknown).Interface().(Unknown)
			// Keys the struct declares or drops are its own: never from an
			// Unknown, which may have been copied from another type.
			forEachMember(u.object(), func(member, key, _ []byte) bool {
				if p.keys.carries(key) {
					if n > 0 {
						w = append(w, ',')
					}
					n++
					w = append(w, member...)
				}
				return true
			})
		}
		return append(w, '}')
	case reflect.Slice, reflect.Array:
		if len(raw) == 0 || raw[0] != '[' {
			return append(w, raw...)
		}
		w = append(w, '[')
		forEachElem(raw, func(i int, val []byte) bool {
			if i > 0 {
				w = append(w, ',')
			}
			if i < v.Len() {
				w = spliceUnknowns(w, val, v.Index(i))
			} else {
				w = append(w, val...)
			}
			return true
		})
		return append(w, ']')
	case reflect.Map:
		if len(raw) == 0 || raw[0] != '{' {
			return append(w, raw...)
		}
		w = append(w, '{')
		n := 0
		forEachMember(raw, func(member, key, val []byte) bool {
			if n > 0 {
				w = append(w, ',')
			}
			n++
			mv := v.MapIndex(reflect.ValueOf(string(key)).Convert(v.Type().Key()))
			w = append(w, member[:len(member)-len(val)]...)
			w = spliceUnknowns(w, val, mv)
			return true
		})
		return append(w, '}')
	}
	return append(w, raw...)
}

func appendTrue(w *[]byte, b []byte) bool {
	*w = append(*w, b...)
	return true
}

// forEachMember calls fn for each member of the JSON object raw, in order, with
// the member's bytes (`"key":value`), its key unquoted, and its value, until fn
// returns false. raw must be valid JSON; anything but an object has no members.
func forEachMember(raw []byte, fn func(member, key, val []byte) bool) {
	i := skipJSONSpace(raw, 0)
	if i >= len(raw) || raw[i] != '{' {
		return
	}
	i++
	for {
		i = skipJSONSpace(raw, i)
		if i >= len(raw) || raw[i] == '}' {
			return
		}
		if raw[i] == ',' {
			i = skipJSONSpace(raw, i+1)
		}
		start := i
		keyEnd := skipJSONString(raw, i)
		key := raw[i+1 : keyEnd-1]
		i = skipJSONSpace(raw, keyEnd)
		i = skipJSONSpace(raw, i+1) // past ':'
		end := skipJSONValue(raw, i)
		member := raw[start:end]
		if i != keyEnd+1 {
			// Space around the colon: rebuild the member compactly, so that it
			// is always `"key":` followed by the value. json.Marshal output
			// never has any, so this only allocates for hand-written JSON.
			member = append(append(append([]byte(nil), raw[start:keyEnd]...), ':'), raw[i:end]...)
		}
		if !fn(member, unquoteJSONKey(key), member[len(member)-(end-i):]) {
			return
		}
		i = end
	}
}

// forEachElem calls fn for each element of the JSON array raw, in order, until
// fn returns false. raw must be valid JSON; anything but an array has none.
func forEachElem(raw []byte, fn func(i int, val []byte) bool) {
	i := skipJSONSpace(raw, 0)
	if i >= len(raw) || raw[i] != '[' {
		return
	}
	i++
	for n := 0; ; n++ {
		i = skipJSONSpace(raw, i)
		if i >= len(raw) || raw[i] == ']' {
			return
		}
		if raw[i] == ',' {
			i = skipJSONSpace(raw, i+1)
		}
		end := skipJSONValue(raw, i)
		if !fn(n, raw[i:end]) {
			return
		}
		i = end
	}
}

// hasOwnUnknown reports whether struct type t (or *t) has a dsorm.Unknown
// field for its own undeclared keys.
func hasOwnUnknown(t reflect.Type) bool {
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct || hasCustomJSON(t) || !needsWalk(t) {
		return false
	}
	p, err := blobPlanFor(t)
	return err == nil && p.unknown != nil
}
