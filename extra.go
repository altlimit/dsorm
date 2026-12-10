package dsorm

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"cloud.google.com/go/datastore"
)

// Extra properties
//
// A stored entity can carry properties the model has no field for: a field was
// removed or renamed, or another service (or a newer version of this one) wrote
// it. dsorm loads such an entity anyway, keeps those properties on the model's
// Base and writes them back unchanged on the next Put, so data written by one
// version of a model survives a round trip through another.

// noSuchStructField is the datastore.ErrFieldMismatch reason LoadStruct gives
// when a property name matches no field of the struct.
const noSuchStructField = "no such struct field"

// propClass is how loadModel treats a stored property name for a model type.
type propClass uint8

const (
	// propMapped: a datastore field of the struct; datastore.LoadStruct loads it.
	propMapped propClass = iota + 1
	// propOwned: the model claims the name with a model tag (id, parent, ns,
	// marshal, encrypt) but does not store it as a datastore field. It is
	// dropped on load and never written back.
	propOwned
	// propExtra: nothing in the model maps the name. It is kept in the
	// model's extra properties and written back on save.
	propExtra
)

// classify reports how property p is treated for model struct type t. The
// result depends only on p's name, so it is cached per type and name.
func (info *typeInfo) classify(t reflect.Type, p datastore.Property) propClass {
	if c, ok := info.propClasses.Load(p.Name); ok {
		return c.(propClass)
	}
	c := propMapped
	if !structHasProp(t, p) {
		c = propExtra
		if info.marshalFields[p.Name] != nil || info.excludeProps[p.Name] {
			c = propOwned
		}
	}
	info.propClasses.Store(p.Name, c)
	return c
}

// structHasProp reports whether datastore.LoadStruct finds a field of struct
// type t for p's name. It loads p alone into a fresh zero struct: only a
// "no such struct field" mismatch means the name is unknown, and LoadStruct
// gives that reason purely from matching the name against the struct's fields.
// Any other outcome, a panic included, counts as known, so the real load
// behaves exactly as it did before extra properties existed.
func structHasProp(t reflect.Type, p datastore.Property) (has bool) {
	defer func() {
		if recover() != nil {
			has = true
		}
	}()
	// Probe with one element: an empty multi-valued property loads nothing,
	// so LoadStruct would never look its name up.
	if sl, ok := p.Value.([]interface{}); ok {
		p.Value = nil
		if len(sl) > 0 {
			p.Value = sl[0]
		}
	}
	err := datastore.LoadStruct(reflect.New(t).Interface(), []datastore.Property{p})
	var fm *datastore.ErrFieldMismatch
	return !errors.As(err, &fm) || fm.Reason != noSuchStructField
}

// setExtraProps stores the properties loadModel found no field for.
func (b *Base) setExtraProps(props []datastore.Property) {
	b.extra = props
}

func (b *Base) getExtraProps() []datastore.Property {
	return b.extra
}

// ExtraProperties returns the entity's properties that the model has no field
// for: properties it was loaded with, plus any added with
// [Base.SetExtraProperty]. They are written back unchanged on the next Put
// unless removed with [Base.DropExtraProperties].
//
// A multi-valued property is a single entry whose Value is []interface{}.
// NoIndex is as stored. The result is a copy; changing it does not change the
// entity.
func (b *Base) ExtraProperties() []datastore.Property {
	if len(b.extra) == 0 {
		return nil
	}
	out := make([]datastore.Property, len(b.extra))
	for i, p := range b.extra {
		out[i] = cloneProperty(p)
	}
	return out
}

// ExtraProperty returns the extra property with the given name (see
// [Base.ExtraProperties]) and whether there is one.
func (b *Base) ExtraProperty(name string) (datastore.Property, bool) {
	for _, p := range b.extra {
		if p.Name == name {
			return cloneProperty(p), true
		}
	}
	return datastore.Property{}, false
}

// SetExtraProperty adds a property the model has no field for, or replaces the
// extra property of the same name. It is written on the next Put, and can be
// queried by name with FilterField unless p.NoIndex is set.
//
// The value is stored as given: it does not go through the model's types,
// hooks or marshal/encrypt options. Keep sensitive data in a model field tagged
// encrypt.
//
// p.Value must be nil, int64, bool, string, float64, []byte, time.Time,
// datastore.GeoPoint, *datastore.Key, *datastore.Entity, or a []interface{} of
// those. A name the model maps (a field, or a model:"id", "parent", "ns",
// marshal or encrypt name) is refused: set the field instead. For a model that
// has not yet been through a client call, that name check runs at Put, which
// then fails.
func (b *Base) SetExtraProperty(p datastore.Property) error {
	if p.Name == "" {
		return errors.New("dsorm: SetExtraProperty: empty property name")
	}
	if strings.HasPrefix(p.Name, "__") && strings.HasSuffix(p.Name, "__") {
		return fmt.Errorf("dsorm: SetExtraProperty: property name %q is reserved by Datastore", p.Name)
	}
	if err := validExtraValue(p.Value, false); err != nil {
		return fmt.Errorf("dsorm: SetExtraProperty %q: %w", p.Name, err)
	}
	if b.entity != nil {
		if err := checkExtraName(reflect.TypeOf(b.entity), p); err != nil {
			return fmt.Errorf("dsorm: SetExtraProperty: %w", err)
		}
	}
	p = cloneProperty(p)
	extra := make([]datastore.Property, 0, len(b.extra)+1)
	replaced := false
	for _, x := range b.extra {
		if x.Name == p.Name {
			x, replaced = p, true
		}
		extra = append(extra, x)
	}
	if !replaced {
		extra = append(extra, p)
	}
	b.extra = extra
	return nil
}

// DropExtraProperties removes the named extra properties (see
// [Base.ExtraProperties]); the next Put deletes them from the stored entity.
// Names that are not extra properties are ignored.
func (b *Base) DropExtraProperties(names ...string) {
	if len(names) == 0 || len(b.extra) == 0 {
		return
	}
	drop := make(map[string]bool, len(names))
	for _, n := range names {
		drop[n] = true
	}
	var extra []datastore.Property
	for _, p := range b.extra {
		if !drop[p.Name] {
			extra = append(extra, p)
		}
	}
	b.extra = extra
}

// DropAllExtraProperties removes every extra property (see
// [Base.ExtraProperties]); the next Put deletes them from the stored entity.
func (b *Base) DropAllExtraProperties() {
	b.extra = nil
}

// checkExtraName returns an error if model type t maps p's name, i.e. p could
// not be stored as an extra property without colliding with the model.
func checkExtraName(t reflect.Type, p datastore.Property) error {
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	if getTypeInfo(t).classify(t, p) != propExtra {
		return fmt.Errorf("property %q is mapped by model %s; set the field instead", p.Name, t)
	}
	return nil
}

// validExtraValue reports whether v is a value Datastore can store in a
// property, so the local store does not accept what Cloud Datastore rejects.
func validExtraValue(v any, inSlice bool) error {
	switch x := v.(type) {
	case nil, int64, bool, string, float64, []byte, time.Time, datastore.GeoPoint, *datastore.Key:
		return nil
	case *datastore.Entity:
		if x == nil {
			return nil
		}
		for _, p := range x.Properties {
			if err := validExtraValue(p.Value, false); err != nil {
				return fmt.Errorf("entity property %q: %w", p.Name, err)
			}
		}
		return nil
	case []interface{}:
		if inSlice {
			return errors.New("a []interface{} value cannot contain another []interface{}")
		}
		for i, e := range x {
			if err := validExtraValue(e, true); err != nil {
				return fmt.Errorf("element %d: %w", i, err)
			}
		}
		return nil
	}
	return fmt.Errorf("unsupported value type %T: use nil, int64, bool, string, float64, []byte, "+
		"time.Time, datastore.GeoPoint, *datastore.Key, *datastore.Entity or []interface{} of those", v)
}

// cloneProperty copies p's slice values so a caller cannot change an entity's
// extra properties through a returned or passed-in Property.
func cloneProperty(p datastore.Property) datastore.Property {
	switch x := p.Value.(type) {
	case []interface{}:
		p.Value = append([]interface{}(nil), x...)
	case []byte:
		p.Value = append([]byte(nil), x...)
	}
	return p
}
