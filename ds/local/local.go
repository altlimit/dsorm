package local

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"math/big"
	"math/bits"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cloud.google.com/go/datastore"
	"github.com/altlimit/dsorm/ds"
	"google.golang.org/api/iterator"
	_ "modernc.org/sqlite"
)

// Compile-time interface assertions
var _ ds.Store = (*Store)(nil)
var _ ds.LocalAccess = (*Store)(nil)

type Store struct {
	basePath string
	dbs      map[string]*sql.DB
	mu       sync.RWMutex

	// cache for kind existence: namespace -> kind -> true
	kindCache map[string]map[string]bool
}

func NewStore(basePath string) *Store {
	return &Store{
		basePath:  basePath,
		dbs:       make(map[string]*sql.DB),
		kindCache: make(map[string]map[string]bool),
	}
}

// Close closes all underlying database connections.
func (c *Store) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var firstErr error
	for ns, db := range c.dbs {
		if err := db.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		delete(c.dbs, ns)
	}
	c.kindCache = make(map[string]map[string]bool)
	return firstErr
}

func (c *Store) getDB(namespace string) (*sql.DB, error) {
	c.mu.RLock()
	db, ok := c.dbs[namespace]
	c.mu.RUnlock()
	if ok {
		return db, nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if db, ok := c.dbs[namespace]; ok {
		return db, nil
	}

	dbName := "default.db"
	if namespace != "" {
		dbName = fmt.Sprintf("%s.db", namespace)
	}
	dbPath := filepath.Join(c.basePath, dbName)

	dbURI := "file:" + filepath.ToSlash(dbPath) + "?_txlock=immediate"
	db, err := sql.Open("sqlite", dbURI)
	if err != nil {
		return nil, err
	}
	// One writer at a time: the sql driver opens multiple connections by
	// default; more than one writer on the same WAL file causes SQLITE_BUSY.
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("PRAGMA journal_mode=WAL;"); err != nil {
		return nil, err
	}
	if _, err := db.Exec("PRAGMA synchronous=NORMAL;"); err != nil {
		return nil, err
	}
	// Wait up to 5 s before returning SQLITE_BUSY.
	if _, err := db.Exec("PRAGMA busy_timeout=5000;"); err != nil {
		return nil, err
	}
	if err := migrateRowKeys(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("local: migrating %s to path row keys: %w", dbPath, err)
	}

	c.dbs[namespace] = db
	c.kindCache[namespace] = make(map[string]bool)

	return db, nil
}

// migrateRowKeys upgrades a database written before row keys held the full
// key path (see keyToColAndID). Those databases keyed every row by its bare
// ID and kept only the immediate parent, as an unescaped "Kind:id", in
// parent_key. Root rows keep their key unless it contains '%' or '/'. Child
// rows get a path key; their grandparents were never stored, so the chain is
// rebuilt by following each parent's own row, and stops at the first
// ancestor with no row.
func migrateRowKeys(db *sql.DB) error {
	var version int
	if err := db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		return err
	}
	if version >= rowKeyVersion {
		return nil
	}

	// _txlock=immediate: the write lock is held from here, so a second
	// process opening the same file waits, then sees the new version.
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := tx.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		return err
	}
	if version >= rowKeyVersion {
		return nil
	}

	tables := make(map[string]bool)
	rows, err := tx.Query(`SELECT name FROM sqlite_master WHERE type = 'table'`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return err
		}
		tables[name] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	isKind := func(name string) bool { return tables[name] && tables[name+"_props"] }

	// oldChain resolves an old parent_key into its ancestors, outermost first,
	// as a new-format ancestorPath. Lookups read the old rows, so all of them
	// happen before any row is rewritten.
	chains := make(map[string]string)
	oldChain := func(parentKey string) (string, error) {
		if path, ok := chains[parentKey]; ok {
			return path, nil
		}
		var elems []string
		seen := make(map[string]bool)
		for cur := parentKey; cur != "" && !seen[cur]; {
			seen[cur] = true
			kind, id, ok := strings.Cut(cur, ":")
			if !ok {
				break
			}
			elems = append(elems, escElem.Replace(kind)+":"+escElem.Replace(id))
			if !isKind(kind) {
				break
			}
			var next sql.NullString
			err := tx.QueryRow(fmt.Sprintf(`SELECT parent_key FROM %q WHERE key = ?`, kind), id).Scan(&next)
			if err == sql.ErrNoRows {
				break
			}
			if err != nil {
				return "", err
			}
			cur = next.String
		}
		slices.Reverse(elems)
		path := strings.Join(elems, "/")
		chains[parentKey] = path
		return path, nil
	}

	type rewrite struct{ kind, oldKey, newKey, newParent string }
	var rewrites []rewrite
	for name := range tables {
		if !isKind(name) {
			continue
		}
		rows, err := tx.Query(fmt.Sprintf(
			`SELECT key, COALESCE(parent_key, '') FROM %q WHERE COALESCE(parent_key, '') != '' OR instr(key, '/') > 0 OR instr(key, '%%') > 0`, name))
		if err != nil {
			return err
		}
		type row struct{ key, parent string }
		var affected []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.key, &r.parent); err != nil {
				rows.Close()
				return err
			}
			affected = append(affected, r)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, r := range affected {
			if r.parent == "" {
				rewrites = append(rewrites, rewrite{name, r.key, escRoot.Replace(r.key), ""})
				continue
			}
			path, err := oldChain(r.parent)
			if err != nil {
				return err
			}
			rewrites = append(rewrites, rewrite{name, r.key, path + "/" + escElem.Replace(r.key), path})
		}
	}

	// Two passes through temporary keys, so no new key can clash with an old
	// one that has not been moved yet. Plain UPDATE (not OR REPLACE): any
	// unexpected clash fails the migration instead of dropping a row.
	tmpKey := func(i int) string { return "\x00migrate:" + strconv.Itoa(i) }
	for i, r := range rewrites {
		if _, err := tx.Exec(fmt.Sprintf(`UPDATE %q SET key = ? WHERE key = ?`, r.kind), tmpKey(i), r.oldKey); err != nil {
			return err
		}
		if _, err := tx.Exec(fmt.Sprintf(`UPDATE %q SET key = ? WHERE key = ?`, r.kind+"_props"), tmpKey(i), r.oldKey); err != nil {
			return err
		}
	}
	for i, r := range rewrites {
		if _, err := tx.Exec(fmt.Sprintf(`UPDATE %q SET key = ?, parent_key = ? WHERE key = ?`, r.kind), r.newKey, r.newParent, tmpKey(i)); err != nil {
			return err
		}
		if _, err := tx.Exec(fmt.Sprintf(`UPDATE %q SET key = ? WHERE key = ?`, r.kind+"_props"), r.newKey, tmpKey(i)); err != nil {
			return err
		}
	}

	if _, err := tx.Exec(fmt.Sprintf(`PRAGMA user_version = %d`, rowKeyVersion)); err != nil {
		return err
	}
	return tx.Commit()
}

// DB returns the *sql.DB for the given namespace, creating it if needed.
// Pass an empty string for the default namespace.
func (c *Store) DB(namespace string) (*sql.DB, error) {
	return c.getDB(namespace)
}

func (c *Store) ensureKind(namespace, kind string, db *sql.DB) error {
	c.mu.RLock()
	exists := c.kindCache[namespace][kind]
	c.mu.RUnlock()
	if exists {
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.kindCache[namespace][kind] {
		return nil
	}

	propsTable := kind + "_props"

	query := fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %q (
			key TEXT PRIMARY KEY,
			parent_key TEXT
		);
		CREATE TABLE IF NOT EXISTS %q (
			key TEXT NOT NULL,
			name TEXT NOT NULL,
			ord INTEGER NOT NULL DEFAULT 0,
			value TEXT,
			no_index INTEGER NOT NULL DEFAULT 0,
			data_type TEXT NOT NULL DEFAULT 'string',
			synthetic INTEGER NOT NULL DEFAULT 0
		);
		CREATE UNIQUE INDEX IF NOT EXISTS %q ON %q(key, name, ord);
		CREATE INDEX IF NOT EXISTS %q ON %q(name, value) WHERE no_index = 0 AND data_type IN ('string','key','time','bytes');
		CREATE INDEX IF NOT EXISTS %q ON %q(name, CAST(value AS REAL)) WHERE no_index = 0 AND data_type IN ('int','float');
		CREATE INDEX IF NOT EXISTS %q ON %q(name, value) WHERE no_index = 0 AND data_type = 'bool';
	`, kind, propsTable,
		"uq_"+kind+"_props", propsTable,
		"idx_"+kind+"_str", propsTable,
		"idx_"+kind+"_num", propsTable,
		"idx_"+kind+"_bool", propsTable,
	)

	if _, err := db.Exec(query); err != nil {
		return err
	}

	// Migrate databases created before embedded-entity subfield indexing: they
	// lack the synthetic column. Best-effort; ignored if the column already
	// exists (newly created tables include it above).
	db.Exec(fmt.Sprintf(`ALTER TABLE %q ADD COLUMN synthetic INTEGER NOT NULL DEFAULT 0`, propsTable))

	c.kindCache[namespace][kind] = true
	return nil
}

// Row keys.
//
// Each kind has a "<Kind>" table and a "<Kind>_props" table, both keyed by the
// entity's row key, which encodes its whole key path (the table fixes the
// kind):
//
//	root entity:  escRoot(id)                 "alice", "42", "%N42"
//	child entity: ancestorPath + "/" + esc(id) "Org:acme/Team:core/alice"
//
// parent_key holds the ancestorPath of the parent: each ancestor as
// "Kind:id", outermost first, joined by "/". Encoding the full path keeps two
// children with the same ID under different parents (or grandparents) apart.
//
// Root keys escape only '%' and '/', so a root key never contains '/' while
// every child key does, and ordinary root IDs are stored exactly as before
// paths were added. Path elements also escape ':' so "Kind:id" splits
// unambiguously.
//
// Numeric IDs are stored in decimal. A name that would read as a number
// ("42") carries the nameMarker prefix ("%N42"), so it never shares a row
// with the ID 42; a literal '%' is always escaped, so the marker cannot occur
// otherwise. Databases from before the marker hold such names unmarked, and
// those rows read back as IDs, as they always did on queries.
const nameMarker = "%N"

var (
	escElem = strings.NewReplacer("%", "%25", "/", "%2F", ":", "%3A")
	escRoot = strings.NewReplacer("%", "%25", "/", "%2F")
	unesc   = strings.NewReplacer("%2F", "/", "%3A", ":", "%25", "%")
)

// rowKeyVersion is the PRAGMA user_version of a database whose rows are keyed
// by full key path; migrateRowKeys upgrades older databases.
const rowKeyVersion = 1

// idComponent encodes k's ID or name as the last part of a row key or path
// element, escaping names with esc.
func idComponent(k *datastore.Key, esc *strings.Replacer) string {
	if k.Name == "" {
		return strconv.FormatInt(k.ID, 10)
	}
	if _, err := strconv.ParseInt(k.Name, 10, 64); err == nil {
		return nameMarker + k.Name // digits and a sign: nothing to escape
	}
	return esc.Replace(k.Name)
}

// keyFromComponent decodes an idComponent into a key of the given kind.
func keyFromComponent(kind, s string) *datastore.Key {
	if name, ok := strings.CutPrefix(s, nameMarker); ok {
		return datastore.NameKey(kind, name, nil)
	}
	return keyFromStrAndKind(kind, unesc.Replace(s))
}

// ancestorPath encodes k and its ancestors for use in a descendant's row key.
func ancestorPath(k *datastore.Key) string {
	elem := escElem.Replace(k.Kind) + ":" + idComponent(k, escElem)
	if k.Parent == nil {
		return elem
	}
	return ancestorPath(k.Parent) + "/" + elem
}

// keyToColAndID returns the kind (table) and row key of k.
func keyToColAndID(k *datastore.Key) (string, string) {
	if k.Parent == nil {
		return k.Kind, idComponent(k, escRoot)
	}
	return k.Kind, ancestorPath(k.Parent) + "/" + idComponent(k, escElem)
}

func getParentKeyStr(k *datastore.Key) string {
	if k.Parent == nil {
		return ""
	}
	return ancestorPath(k.Parent)
}

// keyFromRow rebuilds the key of a row of the given kind from its row key and
// parent_key.
func keyFromRow(kind, rowKey, parentPath, ns string) *datastore.Key {
	id := rowKey
	if i := strings.LastIndexByte(rowKey, '/'); i >= 0 {
		id = rowKey[i+1:]
	}
	k := keyFromComponent(kind, id)
	k.Namespace = ns
	if parentPath == "" {
		return k
	}
	for _, elem := range strings.Split(parentPath, "/") {
		pKind, pID, _ := strings.Cut(elem, ":")
		pk := keyFromComponent(unesc.Replace(pKind), pID)
		pk.Namespace = ns
		pk.Parent = k.Parent
		k.Parent = pk
	}
	return k
}

func keyFromStrAndKind(kind string, keyStr string) *datastore.Key {
	id, err := strconv.ParseInt(keyStr, 10, 64)
	if err == nil {
		return datastore.IDKey(kind, id, nil)
	}
	return datastore.NameKey(kind, keyStr, nil)
}

// convertFilterValue converts special datastore types to their storable representations.
func convertFilterValue(v interface{}) interface{} {
	if v == nil {
		return v
	}
	switch val := v.(type) {
	case *datastore.Key:
		return val.Encode()
	case time.Time:
		return val.Format(time.RFC3339Nano)
	case []byte:
		return base64.StdEncoding.EncodeToString(val)
	default:
		return v
	}
}

// propertyToRow converts a datastore.Property value to its (value string, data_type) for storage.
func propertyToRow(p datastore.Property) (string, string) {
	if p.Value == nil {
		return "", "null"
	}
	switch v := p.Value.(type) {
	case string:
		return v, "string"
	case int64:
		return strconv.FormatInt(v, 10), "int"
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64), "float"
	case bool:
		if v {
			return "true", "bool"
		}
		return "false", "bool"
	case time.Time:
		return v.Format(time.RFC3339Nano), "time"
	case *datastore.Key:
		return v.Encode(), "key"
	case []byte:
		return base64.StdEncoding.EncodeToString(v), "bytes"
	case datastore.GeoPoint:
		data, _ := json.Marshal(v)
		return string(data), "geo"
	case *datastore.Entity:
		var buf bytes.Buffer
		gob.NewEncoder(&buf).Encode(v)
		return base64.StdEncoding.EncodeToString(buf.Bytes()), "entity"
	default:
		data, _ := json.Marshal(v)
		return string(data), "string"
	}
}

// propRow is a single row to be written to a kind_props table.
type propRow struct {
	name      string
	ord       int
	value     string
	noIndex   int
	dataType  string
	synthetic int
}

// buildPropRows converts a PropertyList into the rows to store in kind_props.
//
// In addition to a row per (multi-valued) property, embedded entity values
// (the default representation of a nested struct) also produce "synthetic"
// flattened index rows with dotted names (e.g. "customer.id"). This mirrors
// real Datastore, which indexes an embedded entity's subfields server-side and
// exposes them as queryable dotted paths. The original entity row is kept too
// (synthetic = 0) so loads can reconstruct the nested struct; synthetic rows
// are query-only and excluded from loads.
func buildPropRows(pl datastore.PropertyList) []propRow {
	var rows []propRow
	synthOrd := make(map[string]int)
	for _, p := range pl {
		noIndex := 0
		if p.NoIndex {
			noIndex = 1
		}

		// Handle multi-valued properties (slices).
		var vals []interface{}
		if sl, ok := p.Value.([]interface{}); ok {
			vals = sl
		} else {
			vals = []interface{}{p.Value}
		}

		for ord, elemVal := range vals {
			singleProp := datastore.Property{Name: p.Name, Value: elemVal, NoIndex: p.NoIndex}
			valStr, dataType := propertyToRow(singleProp)
			rows = append(rows, propRow{name: p.Name, ord: ord, value: valStr, noIndex: noIndex, dataType: dataType})

			// Emit synthetic flattened rows for embedded entity subfields.
			if ent, ok := elemVal.(*datastore.Entity); ok {
				rows = appendEntityIndexRows(rows, p.Name, ent, synthOrd)
			}
		}
	}
	return rows
}

// appendEntityIndexRows recursively emits synthetic flattened index rows for an
// embedded entity's subfields. Each subfield keeps its own NoIndex setting, so a
// noindex subfield stays non-queryable — matching Datastore. The ord for
// synthetic rows is a per-name counter purely to keep (key, name, ord) unique;
// synthetic rows are never loaded, so the exact ord value is immaterial.
func appendEntityIndexRows(rows []propRow, prefix string, ent *datastore.Entity, synthOrd map[string]int) []propRow {
	for _, sp := range ent.Properties {
		name := prefix + "." + sp.Name
		noIndex := 0
		if sp.NoIndex {
			noIndex = 1
		}

		var vals []interface{}
		if sl, ok := sp.Value.([]interface{}); ok {
			vals = sl
		} else {
			vals = []interface{}{sp.Value}
		}

		for _, elemVal := range vals {
			if subEnt, ok := elemVal.(*datastore.Entity); ok {
				rows = appendEntityIndexRows(rows, name, subEnt, synthOrd)
				continue
			}
			singleProp := datastore.Property{Name: name, Value: elemVal, NoIndex: sp.NoIndex}
			valStr, dataType := propertyToRow(singleProp)
			rows = append(rows, propRow{name: name, ord: synthOrd[name], value: valStr, noIndex: noIndex, dataType: dataType, synthetic: 1})
			synthOrd[name]++
		}
	}
	return rows
}

// rowToProperty reconstructs a datastore.Property from kind_props row data.
func rowToProperty(name, value, dataType string, noIndex bool) datastore.Property {
	p := datastore.Property{Name: name, NoIndex: noIndex}
	switch dataType {
	case "null":
		p.Value = nil
	case "string":
		p.Value = value
	case "int":
		v, _ := strconv.ParseInt(value, 10, 64)
		p.Value = v
	case "float":
		v, _ := strconv.ParseFloat(value, 64)
		p.Value = v
	case "bool":
		p.Value = value == "true"
	case "time":
		v, _ := time.Parse(time.RFC3339Nano, value)
		p.Value = v
	case "key":
		v, _ := datastore.DecodeKey(value)
		p.Value = v
	case "bytes":
		v, _ := base64.StdEncoding.DecodeString(value)
		p.Value = v
	case "geo":
		var gp datastore.GeoPoint
		json.Unmarshal([]byte(value), &gp)
		p.Value = gp
	case "entity":
		data, _ := base64.StdEncoding.DecodeString(value)
		var e datastore.Entity
		gob.NewDecoder(bytes.NewReader(data)).Decode(&e)
		p.Value = &e
	default:
		p.Value = value
	}
	return p
}

// filterDataType determines the storage data_type from a Go filter value.
func filterDataType(v interface{}) string {
	switch v.(type) {
	case int, int8, int16, int32, int64:
		return "int"
	case float32, float64:
		return "float"
	case bool:
		return "bool"
	case time.Time:
		return "time"
	case *datastore.Key:
		return "key"
	case []byte:
		return "bytes"
	case string:
		return "string"
	default:
		return "string"
	}
}

// filterValueStr converts a filter value to the string representation used in kind_props.
func filterValueStr(v interface{}) string {
	cv := convertFilterValue(v)
	switch val := cv.(type) {
	case string:
		return val
	case int64:
		return strconv.FormatInt(val, 10)
	case int:
		return strconv.Itoa(val)
	case float64:
		return strconv.FormatFloat(val, 'f', -1, 64)
	case bool:
		if val {
			return "true"
		}
		return "false"
	default:
		data, _ := json.Marshal(val)
		return string(data)
	}
}

// loadPropsForKeys loads PropertyLists from kind_props for the given keys.
// Returns a map from key string to PropertyList.
func loadPropsForKeys(db *sql.DB, col string, keyStrs []string) (map[string]datastore.PropertyList, error) {
	if len(keyStrs) == 0 {
		return nil, nil
	}
	propsTable := col + "_props"
	var placeholders []string
	var args []interface{}
	for _, k := range keyStrs {
		placeholders = append(placeholders, "?")
		args = append(args, k)
	}
	query := fmt.Sprintf(`SELECT key, name, ord, value, no_index, data_type FROM %q WHERE key IN (%s) AND synthetic = 0 ORDER BY key, name, ord`,
		propsTable, strings.Join(placeholders, ","))
	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make(map[string]datastore.PropertyList)
	// Track which (key,name) combos have multiple ords for slice reconstruction
	type propGroup struct {
		name    string
		values  []interface{}
		noIndex bool
	}
	keyProps := make(map[string][]*propGroup)     // key -> ordered list of propGroups
	keyPropIdx := make(map[string]map[string]int) // key -> name -> index in keyProps[key]

	for rows.Next() {
		var keyStr, name, dataType string
		var ord int
		var value sql.NullString
		var noIndex int
		if err := rows.Scan(&keyStr, &name, &ord, &value, &noIndex, &dataType); err != nil {
			return nil, err
		}

		valStr := ""
		if value.Valid {
			valStr = value.String
		}
		p := rowToProperty(name, valStr, dataType, noIndex == 1)

		if _, ok := keyPropIdx[keyStr]; !ok {
			keyPropIdx[keyStr] = make(map[string]int)
		}

		if idx, exists := keyPropIdx[keyStr][name]; exists {
			// Multi-valued property: accumulate values
			keyProps[keyStr][idx].values = append(keyProps[keyStr][idx].values, p.Value)
		} else {
			// First occurrence of this property name
			keyPropIdx[keyStr][name] = len(keyProps[keyStr])
			keyProps[keyStr] = append(keyProps[keyStr], &propGroup{
				name:    name,
				values:  []interface{}{p.Value},
				noIndex: noIndex == 1,
			})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// Build PropertyLists from grouped data
	for keyStr, groups := range keyProps {
		var pl datastore.PropertyList
		for _, g := range groups {
			if len(g.values) == 1 {
				pl = append(pl, datastore.Property{
					Name:    g.name,
					Value:   g.values[0],
					NoIndex: g.noIndex,
				})
			} else {
				// Multi-valued: store as []interface{} slice
				pl = append(pl, datastore.Property{
					Name:    g.name,
					Value:   g.values,
					NoIndex: g.noIndex,
				})
			}
		}
		result[keyStr] = pl
	}
	return result, nil
}

const epoch = 1735689600000

// lastIDPayload is the payload of the most recent generateID call in this
// process; payloads only ever increase, so IDs never repeat in-process.
var lastIDPayload atomic.Int64

// generateID allocates an ID for an incomplete key. The payload is the
// millisecond since epoch followed by 10 bits that start at a random value
// and count up when several IDs share a millisecond. The bit-reversal that
// spreads the IDs out maps payloads one-to-one, so distinct payloads give
// distinct IDs. Another process sharing the database can still pick the
// same ID; the write paths check for that (see takenIDs).
//
// It is a variable so tests can force an ID that is already taken.
var generateID = nextID

func nextID() int64 {
	now := time.Now().UnixMilli() - epoch
	randNum, _ := rand.Int(rand.Reader, big.NewInt(1024))
	payload := (now << 10) | randNum.Int64()
	for {
		last := lastIDPayload.Load()
		next := payload
		if next <= last {
			next = last + 1
		}
		if lastIDPayload.CompareAndSwap(last, next) {
			payload = next
			break
		}
	}
	reversed := bits.Reverse64(uint64(payload))
	scrambled := int64(reversed >> (64 - 52))
	finalID := scrambled | (1 << 52)
	return finalID
}

// takenIDs reports which of the given auto-allocated keys of one kind already
// have a row. Writes upsert, so without this check an allocated ID that
// another process also picked would silently replace that entity. Call it
// inside the write transaction (the DB uses _txlock=immediate, so the write
// lock is held from BEGIN and no row can appear between check and insert).
func takenIDs(tx *sql.Tx, col string, keys []*datastore.Key) ([]*datastore.Key, error) {
	const chunk = 500
	var taken []*datastore.Key
	for lo := 0; lo < len(keys); lo += chunk {
		hi := min(lo+chunk, len(keys))
		byID := make(map[string]*datastore.Key, hi-lo)
		args := make([]interface{}, 0, hi-lo)
		for _, k := range keys[lo:hi] {
			_, id := keyToColAndID(k)
			byID[id] = k
			args = append(args, id)
		}
		q := fmt.Sprintf(`SELECT key FROM %q WHERE key IN (?%s)`, col, strings.Repeat(",?", len(args)-1))
		rows, err := tx.Query(q, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return nil, err
			}
			taken = append(taken, byID[id])
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return taken, nil
}

// reallocateTakenIDs gives a fresh ID to every allocated key whose ID already
// has a row. Only safe where nothing has seen the IDs yet (non-transactional
// PutMulti hands keys back after the write).
func reallocateTakenIDs(tx *sql.Tx, col string, keys []*datastore.Key) error {
	for range 10 {
		taken, err := takenIDs(tx, col, keys)
		if err != nil || len(taken) == 0 {
			return err
		}
		for _, k := range taken {
			k.ID = generateID()
		}
		keys = taken
	}
	return fmt.Errorf("local: could not allocate an unused ID for kind %q", col)
}

// toPropertyList converts an entity to its properties. For a
// PropertyLoadSaver it calls Save(), which runs dsorm's BeforeSave hook, so
// never call it while holding a write transaction (see PutMulti).
func toPropertyList(src interface{}) (datastore.PropertyList, error) {
	var pl datastore.PropertyList
	switch s := src.(type) {
	case datastore.PropertyLoadSaver:
		props, err := s.Save()
		if err != nil {
			return nil, err
		}
		pl = props
	case datastore.PropertyList:
		pl = s
	case *datastore.PropertyList:
		pl = *s
	default:
		props, err := datastore.SaveStruct(src)
		if err != nil {
			return nil, err
		}
		pl = props
	}
	// Store typed nil pointers as null.
	for j, p := range pl {
		if p.Value != nil {
			val := reflect.ValueOf(p.Value)
			if val.Kind() == reflect.Ptr && val.IsNil() {
				pl[j].Value = nil
			}
		}
	}
	return pl, nil
}

// setBatchError is a helper to set the same error for all indices in a batch.
func setBatchError(me datastore.MultiError, indices []int, err error) {
	for _, idx := range indices {
		me[idx] = err
	}
}

func (c *Store) Get(ctx context.Context, key *datastore.Key, dst interface{}) error {
	col, id := keyToColAndID(key)
	db, err := c.getDB(key.Namespace)
	if err != nil {
		return err
	}
	if err := c.ensureKind(key.Namespace, col, db); err != nil {
		return err
	}

	// Check existence in kind table
	var exists int
	err = db.QueryRow(fmt.Sprintf(`SELECT 1 FROM %q WHERE key = ?`, col), id).Scan(&exists)
	if err != nil {
		if err == sql.ErrNoRows || strings.Contains(err.Error(), "no such table") {
			return datastore.ErrNoSuchEntity
		}
		return err
	}

	// Load properties from kind_props
	propsMap, err := loadPropsForKeys(db, col, []string{id})
	if err != nil {
		return err
	}
	pl := propsMap[id]

	return loadPropertyList(pl, reflect.ValueOf(dst))
}

func (c *Store) GetMulti(ctx context.Context, keys []*datastore.Key, dst interface{}) error {
	if len(keys) == 0 {
		return nil
	}

	v := reflect.ValueOf(dst)
	if v.Kind() == reflect.Ptr {
		v = v.Elem()
	}

	me := make(datastore.MultiError, len(keys))
	hasErr := false

	// Group keys by namespace+kind for batched queries
	type batchKey struct{ ns, col string }
	batches := make(map[batchKey][]*datastore.Key)
	batchIdxs := make(map[batchKey][]int)

	for i, k := range keys {
		col, _ := keyToColAndID(k)
		bk := batchKey{k.Namespace, col}
		batches[bk] = append(batches[bk], k)
		batchIdxs[bk] = append(batchIdxs[bk], i)
	}

	for bk, bKeys := range batches {
		ns, col := bk.ns, bk.col
		db, err := c.getDB(ns)
		if err != nil {
			setBatchError(me, batchIdxs[bk], err)
			hasErr = true
			continue
		}
		if err := c.ensureKind(ns, col, db); err != nil {
			setBatchError(me, batchIdxs[bk], err)
			hasErr = true
			continue
		}

		// Build ID -> original index map
		idToIdxs := make(map[string][]int)
		var placeholders []string
		var args []interface{}
		for bi, k := range bKeys {
			_, id := keyToColAndID(k)
			origIdx := batchIdxs[bk][bi]
			idToIdxs[id] = append(idToIdxs[id], origIdx)
			placeholders = append(placeholders, "?")
			args = append(args, id)
		}

		// Check which keys exist in kind table
		query := fmt.Sprintf(`SELECT key FROM %q WHERE key IN (%s)`, col, strings.Join(placeholders, ","))
		rows, err := db.Query(query, args...)
		if err != nil {
			setBatchError(me, batchIdxs[bk], err)
			hasErr = true
			continue
		}

		var foundKeys []string
		found := make(map[string]bool)
		for rows.Next() {
			var keyStr string
			if err := rows.Scan(&keyStr); err != nil {
				rows.Close()
				setBatchError(me, batchIdxs[bk], err)
				hasErr = true
				break
			}
			found[keyStr] = true
			foundKeys = append(foundKeys, keyStr)
		}
		if err := rows.Err(); err != nil {
			setBatchError(me, batchIdxs[bk], err)
			hasErr = true
		}
		rows.Close()

		// Load properties for found keys
		if len(foundKeys) > 0 {
			propsMap, err := loadPropsForKeys(db, col, foundKeys)
			if err != nil {
				setBatchError(me, batchIdxs[bk], err)
				hasErr = true
			} else {
				for keyStr, pl := range propsMap {
					for _, origIdx := range idToIdxs[keyStr] {
						if err := loadPropertyList(pl, elemDst(v, origIdx)); err != nil {
							me[origIdx] = err
							hasErr = true
						}
					}
				}
				// Handle found keys with no properties
				for _, keyStr := range foundKeys {
					if _, hasPl := propsMap[keyStr]; !hasPl {
						for _, origIdx := range idToIdxs[keyStr] {
							if err := loadPropertyList(nil, elemDst(v, origIdx)); err != nil {
								me[origIdx] = err
								hasErr = true
							}
						}
					}
				}
			}
		}

		// Mark missing keys as ErrNoSuchEntity
		for id, idxs := range idToIdxs {
			if !found[id] {
				for _, idx := range idxs {
					me[idx] = datastore.ErrNoSuchEntity
					hasErr = true
				}
			}
		}
	}

	if hasErr {
		return me
	}
	return nil
}

func (c *Store) Put(ctx context.Context, key *datastore.Key, src interface{}) (*datastore.Key, error) {
	keys, err := c.PutMulti(ctx, []*datastore.Key{key}, []interface{}{src})
	if err != nil {
		if me, ok := err.(datastore.MultiError); ok {
			return nil, me[0]
		}
		return nil, err
	}
	return keys[0], nil
}

func (c *Store) PutMulti(ctx context.Context, keys []*datastore.Key, src interface{}) ([]*datastore.Key, error) {
	v := reflect.ValueOf(src)
	if v.Kind() == reflect.Ptr {
		v = v.Elem()
	}

	me := make(datastore.MultiError, len(keys))
	hasErr := false

	// Group keys by collection and namespace to batch inserts
	type batchKey struct{ ns, col string }
	batches := make(map[batchKey][]*datastore.Key)
	batchIdxs := make(map[batchKey][]int)
	batchAllocated := make(map[batchKey][]*datastore.Key)

	for i, k := range keys {
		allocated := k.Name == "" && k.ID == 0
		if allocated {
			k.ID = generateID()
		}

		col, _ := keyToColAndID(k)
		bk := batchKey{k.Namespace, col}
		batches[bk] = append(batches[bk], k)
		batchIdxs[bk] = append(batchIdxs[bk], i)
		if allocated {
			batchAllocated[bk] = append(batchAllocated[bk], k)
		}
	}

	// Build every property list before any write transaction opens: Save()
	// runs model hooks (dsorm's BeforeSave), which may read the store, and
	// the store has a single connection that an open transaction holds.
	pls := make([]datastore.PropertyList, len(keys))
	for i := range keys {
		pl, err := toPropertyList(v.Index(i).Interface())
		if err != nil {
			me[i] = err
			hasErr = true
			continue
		}
		pls[i] = pl
	}

	for bk, bKeys := range batches {
		ns, col := bk.ns, bk.col
		db, err := c.getDB(ns)
		if err != nil {
			setBatchError(me, batchIdxs[bk], err)
			hasErr = true
			continue
		}
		if err := c.ensureKind(ns, col, db); err != nil {
			setBatchError(me, batchIdxs[bk], err)
			hasErr = true
			continue
		}

		propsTable := col + "_props"

		// All steps (ID check, delete props, upsert main, insert props) must
		// be atomic. The DB is opened with _txlock=immediate, so the write
		// lock is held from BEGIN: no other writer can take an allocated ID
		// between the check and the insert.
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			setBatchError(me, batchIdxs[bk], err)
			hasErr = true
			continue
		}
		if err := reallocateTakenIDs(tx, col, batchAllocated[bk]); err != nil {
			tx.Rollback()
			setBatchError(me, batchIdxs[bk], err)
			hasErr = true
			continue
		}

		var mainArgs []interface{}
		var mainPlaceholders []string

		var propsArgs []interface{}
		var propsPlaceholders []string

		var delArgs []interface{}
		var delPlaceholders []string

		for bi, k := range bKeys {
			i := batchIdxs[bk][bi]
			if me[i] != nil {
				continue // Save failed
			}
			_, id := keyToColAndID(k)
			parentKey := getParentKeyStr(k)
			pl := pls[i]

			// Build property rows for kind_props (including synthetic flattened
			// index rows for embedded entity subfields).
			for _, r := range buildPropRows(pl) {
				propsPlaceholders = append(propsPlaceholders, "(?, ?, ?, ?, ?, ?, ?)")
				propsArgs = append(propsArgs, id, r.name, r.ord, r.value, r.noIndex, r.dataType, r.synthetic)
			}

			delPlaceholders = append(delPlaceholders, "?")
			delArgs = append(delArgs, id)

			mainPlaceholders = append(mainPlaceholders, "(?, ?)")
			mainArgs = append(mainArgs, id, parentKey)
		}

		batchErr := func() error {
			// Delete old property rows first
			if len(delPlaceholders) > 0 {
				delQuery := fmt.Sprintf(`DELETE FROM %q WHERE key IN (%s)`, propsTable, strings.Join(delPlaceholders, ","))
				if _, err := tx.Exec(delQuery, delArgs...); err != nil {
					return err
				}
			}

			// Insert/replace main rows (key + parent_key only)
			if len(mainPlaceholders) > 0 {
				query := fmt.Sprintf(`INSERT OR REPLACE INTO %q (key, parent_key) VALUES %s`, col, strings.Join(mainPlaceholders, ", "))
				if _, err := tx.Exec(query, mainArgs...); err != nil {
					return err
				}
			}

			// Insert property rows
			if len(propsPlaceholders) > 0 {
				propsQuery := fmt.Sprintf(`INSERT OR REPLACE INTO %q (key, name, ord, value, no_index, data_type, synthetic) VALUES %s`, propsTable, strings.Join(propsPlaceholders, ", "))
				if _, err := tx.Exec(propsQuery, propsArgs...); err != nil {
					return err
				}
			}
			return nil
		}()

		if batchErr != nil {
			tx.Rollback()
			setBatchError(me, batchIdxs[bk], batchErr)
			hasErr = true
			continue
		}
		if err := tx.Commit(); err != nil {
			setBatchError(me, batchIdxs[bk], err)
			hasErr = true
		}
	}

	if hasErr {
		return keys, me
	}
	return keys, nil
}

func (c *Store) Delete(ctx context.Context, key *datastore.Key) error {
	col, id := keyToColAndID(key)
	db, err := c.getDB(key.Namespace)
	if err != nil {
		return err
	}
	if err := c.ensureKind(key.Namespace, col, db); err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(fmt.Sprintf(`DELETE FROM %q WHERE key = ?`, col+"_props"), id); err != nil {
		tx.Rollback()
		return err
	}
	if _, err := tx.Exec(fmt.Sprintf(`DELETE FROM %q WHERE key = ?`, col), id); err != nil {
		tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (c *Store) DeleteMulti(ctx context.Context, keys []*datastore.Key) error {
	if len(keys) == 0 {
		return nil
	}

	me := make(datastore.MultiError, len(keys))
	hasErr := false

	// Group keys by namespace+kind for batched deletes
	type batchKey struct{ ns, col string }
	batches := make(map[batchKey][]*datastore.Key)
	batchIdxs := make(map[batchKey][]int)

	for i, k := range keys {
		col, _ := keyToColAndID(k)
		bk := batchKey{k.Namespace, col}
		batches[bk] = append(batches[bk], k)
		batchIdxs[bk] = append(batchIdxs[bk], i)
	}

	for bk, bKeys := range batches {
		ns, col := bk.ns, bk.col
		db, err := c.getDB(ns)
		if err != nil {
			setBatchError(me, batchIdxs[bk], err)
			hasErr = true
			continue
		}
		if err := c.ensureKind(ns, col, db); err != nil {
			setBatchError(me, batchIdxs[bk], err)
			hasErr = true
			continue
		}

		var placeholders []string
		var args []interface{}
		for _, k := range bKeys {
			_, id := keyToColAndID(k)
			placeholders = append(placeholders, "?")
			args = append(args, id)
		}

		inClause := strings.Join(placeholders, ",")

		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			setBatchError(me, batchIdxs[bk], err)
			hasErr = true
			continue
		}

		batchErr := func() error {
			// Delete property rows first
			delPropsQuery := fmt.Sprintf(`DELETE FROM %q WHERE key IN (%s)`, col+"_props", inClause)
			if _, err := tx.Exec(delPropsQuery, args...); err != nil {
				return err
			}
			// Delete main rows
			delQuery := fmt.Sprintf(`DELETE FROM %q WHERE key IN (%s)`, col, inClause)
			if _, err := tx.Exec(delQuery, args...); err != nil {
				return err
			}
			return nil
		}()

		if batchErr != nil {
			tx.Rollback()
			setBatchError(me, batchIdxs[bk], batchErr)
			hasErr = true
			continue
		}
		if err := tx.Commit(); err != nil {
			setBatchError(me, batchIdxs[bk], err)
			hasErr = true
		}
	}

	if hasErr {
		return me
	}
	return nil
}

// loadPropertyList loads a PropertyList into a destination value.
// elemDst returns where GetMulti loads element i of the destination slice v,
// accepting the slice forms Cloud Datastore does: []T and []*T (load into the
// element itself) and []interface{} of struct pointers (load into the pointer
// the interface holds; its address would be an *interface{}). ds.Client.Get
// passes []interface{}{dst} when no cache is configured.
func elemDst(v reflect.Value, i int) reflect.Value {
	e := v.Index(i)
	if e.Kind() == reflect.Interface {
		return e.Elem()
	}
	return e.Addr()
}

func loadPropertyList(pl datastore.PropertyList, dst reflect.Value) error {
	if !dst.IsValid() { // a nil []interface{} element
		return datastore.ErrInvalidEntityType
	}
	// When dst comes from a slice of pointers (e.g. []*CustomRecord),
	// Addr() produces **T. Dereference to get *T for interface checks.
	if dst.Kind() == reflect.Ptr && dst.Elem().Kind() == reflect.Ptr {
		dst = dst.Elem()
	}

	if pls, ok := dst.Interface().(datastore.PropertyLoadSaver); ok {
		return pls.Load(pl)
	}

	if plPtr, ok := dst.Interface().(*datastore.PropertyList); ok {
		*plPtr = pl
		return nil
	}

	return datastore.LoadStruct(dst.Interface(), pl)
}

type localIterator struct {
	idx        int
	keys       []*datastore.Key
	propLists  []datastore.PropertyList
	page       int
	totalPages int
	doneErr    error
}

func (it *localIterator) Next(dst interface{}) (*datastore.Key, error) {
	if it.doneErr != nil {
		return nil, it.doneErr
	}
	if it.idx >= len(it.keys) {
		return nil, iterator.Done
	}
	k := it.keys[it.idx]
	pl := it.propLists[it.idx]
	it.idx++

	if dst != nil {
		if err := loadPropertyList(pl, reflect.ValueOf(dst)); err != nil {
			return nil, err
		}
	}
	return k, nil
}

func (it *localIterator) Cursor() (string, error) {
	nextPage := it.page + 1
	if it.totalPages > 0 && nextPage > it.totalPages {
		return "", nil
	}
	return fmt.Sprintf("%d:%d", nextPage, it.totalPages), nil
}

func (c *Store) Run(ctx context.Context, q ds.Query) ds.Iterator {
	col := q.Kind()

	// Determine namespace: prefer explicit query namespace, then ancestor namespace
	ns := q.GetNamespace()
	if ns == "" {
		if anc := q.GetAncestor(); anc != nil {
			ns = anc.Namespace
		}
	}

	db, err := c.getDB(ns)
	if err != nil {
		return &localIterator{doneErr: err}
	}

	if err := c.ensureKind(ns, col, db); err != nil {
		return &localIterator{doneErr: err}
	}

	propsTable := col + "_props"

	var conditions []string
	var args []interface{}
	var joins []string

	idxAlias := 0

	for _, f := range q.Filters() {
		op := f.Op
		if op == "" {
			op = "="
		}

		alias := fmt.Sprintf("i%d", idxAlias)
		idxAlias++

		dt := filterDataType(f.Value)
		isNumeric := dt == "int" || dt == "float"

		joins = append(joins, fmt.Sprintf("JOIN %q %s ON main.key = %s.key AND %s.no_index = 0", propsTable, alias, alias, alias))

		conditions = append(conditions, fmt.Sprintf("%s.name = ?", alias))
		args = append(args, f.Field)

		// Add data_type condition for proper index usage
		if isNumeric {
			conditions = append(conditions, fmt.Sprintf("%s.data_type IN ('int','float')", alias))
		} else {
			conditions = append(conditions, fmt.Sprintf("%s.data_type = ?", alias))
			args = append(args, dt)
		}

		valExpr := alias + ".value"
		if isNumeric {
			valExpr = fmt.Sprintf("CAST(%s.value AS REAL)", alias)
		}

		opUpper := strings.ToUpper(strings.TrimSpace(op))

		if opUpper == "IN" || opUpper == "NOT-IN" || opUpper == "NOT IN" {
			realOp := "IN"
			if opUpper == "NOT-IN" || opUpper == "NOT IN" {
				realOp = "NOT IN"
			}

			vVal := reflect.ValueOf(f.Value)
			if vVal.Kind() == reflect.Slice || vVal.Kind() == reflect.Array {
				var placeholders []string
				for i := 0; i < vVal.Len(); i++ {
					elem := vVal.Index(i).Interface()
					placeholders = append(placeholders, "?")
					args = append(args, filterValueStr(elem))
				}
				if len(placeholders) > 0 {
					conditions = append(conditions, fmt.Sprintf("%s %s (%s)", valExpr, realOp, strings.Join(placeholders, ",")))
				} else {
					if realOp == "IN" {
						conditions = append(conditions, "1=0")
					} else {
						conditions = append(conditions, "1=1")
					}
				}
			} else {
				conditions = append(conditions, fmt.Sprintf("%s %s (?)", valExpr, realOp))
				args = append(args, filterValueStr(f.Value))
			}
		} else {
			conditions = append(conditions, fmt.Sprintf("%s %s ?", valExpr, op))
			args = append(args, filterValueStr(f.Value))
		}
	}

	if anc := q.GetAncestor(); anc != nil {
		// Like Datastore: every descendant at any depth, plus the ancestor
		// itself when it is of the queried kind. Path elements escape '/',
		// so a descendant's parent_key is the ancestor's path, or that path
		// followed by "/" ('0' is the byte after '/', bounding the range).
		path := ancestorPath(anc)
		cond := "main.parent_key = ? OR (main.parent_key >= ? AND main.parent_key < ?)"
		args = append(args, path, path+"/", path+"0")
		if anc.Kind == col {
			_, self := keyToColAndID(anc)
			cond += " OR main.key = ?"
			args = append(args, self)
		}
		conditions = append(conditions, "("+cond+")")
	}

	queryStr := fmt.Sprintf("SELECT DISTINCT main.key, main.parent_key FROM %q main", col)
	if len(joins) > 0 {
		queryStr += " " + strings.Join(joins, " ")
	}

	// Build ORDER BY LEFT JOINs
	var orderJoinArgs []interface{}
	var orderStrs []string
	if len(q.Orders()) > 0 {
		for _, o := range q.Orders() {
			dir := "ASC"
			if o.Direction == "desc" || strings.HasPrefix(strings.ToLower(o.Direction), "-") {
				dir = "DESC"
			}

			alias := fmt.Sprintf("i%d", idxAlias)
			idxAlias++

			queryStr += fmt.Sprintf(" LEFT JOIN %q %s ON main.key = %s.key AND %s.name = ? AND %s.no_index = 0", propsTable, alias, alias, alias, alias)
			orderJoinArgs = append(orderJoinArgs, o.Field)

			// Sort behavior is a property of the stored value's type, not of
			// whether a filter happens to reference the field. Drive it off the
			// joined row's data_type: numeric props (int/float) sort by their
			// REAL value, everything else falls back to text. The text key also
			// breaks ties between equal numeric values.
			orderStrs = append(orderStrs, fmt.Sprintf(
				"CASE WHEN %s.data_type IN ('int','float') THEN CAST(%s.value AS REAL) END %s, %s.value %s",
				alias, alias, dir, alias, dir))
		}
	}

	if len(conditions) > 0 {
		queryStr += " WHERE " + strings.Join(conditions, " AND ")
	}
	if len(orderStrs) > 0 {
		queryStr += " ORDER BY " + strings.Join(orderStrs, ", ")
	} else {
		queryStr += " ORDER BY main.key ASC"
	}

	// Combine args: ORDER BY LEFT JOIN args first, then condition args.
	finalArgs := append(orderJoinArgs, args...)

	// Parse page-based cursor.
	page := 1
	if cStr := q.GetCursor(); cStr != "" {
		parts := strings.SplitN(cStr, ":", 2)
		if p, err := strconv.Atoi(parts[0]); err == nil && p > 0 {
			page = p
		}
	}

	// Pagination
	totalPages := 0
	limit := q.GetLimit()
	if limit > 0 {
		countQuery := fmt.Sprintf("SELECT COUNT(DISTINCT main.key) FROM %q main", col)
		if len(joins) > 0 {
			countQuery += " " + strings.Join(joins, " ")
		}
		if len(conditions) > 0 {
			countQuery += " WHERE " + strings.Join(conditions, " AND ")
		}
		var totalRows int
		if err := db.QueryRow(countQuery, args...).Scan(&totalRows); err != nil {
			return &localIterator{doneErr: fmt.Errorf("count query: %w", err)}
		}
		totalPages = (totalRows + limit - 1) / limit

		offset := (page - 1) * limit
		if q.GetOffset() > 0 {
			offset += q.GetOffset()
		}
		queryStr += " LIMIT " + strconv.Itoa(limit) + " OFFSET " + strconv.Itoa(offset)
	} else {
		if q.GetOffset() > 0 {
			queryStr += " OFFSET " + strconv.Itoa(q.GetOffset())
		}
	}

	rows, err := db.Query(queryStr, finalArgs...)
	if err != nil {
		return &localIterator{doneErr: err}
	}
	defer rows.Close()

	// Collect all matching keys
	var resultKeys []*datastore.Key
	var keyStrs []string

	for rows.Next() {
		var keyStr string
		var parentKeyStr sql.NullString
		if err := rows.Scan(&keyStr, &parentKeyStr); err != nil {
			return &localIterator{doneErr: err}
		}
		resultKeys = append(resultKeys, keyFromRow(col, keyStr, parentKeyStr.String, ns))
		keyStrs = append(keyStrs, keyStr)
	}
	if err := rows.Err(); err != nil {
		return &localIterator{doneErr: err}
	}

	// Load properties for all result keys
	var propLists []datastore.PropertyList
	if len(keyStrs) > 0 {
		propsMap, err := loadPropsForKeys(db, col, keyStrs)
		if err != nil {
			return &localIterator{doneErr: err}
		}
		for _, ks := range keyStrs {
			propLists = append(propLists, propsMap[ks])
		}
	}

	return &localIterator{
		keys:       resultKeys,
		propLists:  propLists,
		page:       page,
		totalPages: totalPages,
	}
}

// txAttempts matches Cloud Datastore's default: RunInTransaction retries f
// when Commit reports datastore.ErrConcurrentTransaction.
const txAttempts = 3

func (c *Store) RunInTransaction(ctx context.Context, f func(tx ds.TransactionStore) error, opts ...datastore.TransactionOption) (*datastore.Commit, error) {
	for attempt := 1; ; attempt++ {
		txStore := c.newTxStore(ctx)
		if err := f(txStore); err != nil {
			return nil, err
		}
		cmt, err := txStore.Commit()
		if err == datastore.ErrConcurrentTransaction && attempt < txAttempts {
			continue
		}
		return cmt, err
	}
}

func (c *Store) NewTransaction(ctx context.Context, opts ...datastore.TransactionOption) (ds.TransactionStore, error) {
	return c.newTxStore(ctx), nil
}

func (c *Store) newTxStore(ctx context.Context) *localTxStore {
	return &localTxStore{
		Store:     c,
		ctx:       ctx,
		puts:      make(map[string]interface{}),
		putKeys:   make(map[string]*datastore.Key),
		dels:      make(map[string]*datastore.Key),
		allocated: make(map[string]bool),
	}
}

type localTxStore struct {
	*Store
	ctx     context.Context
	mu      sync.Mutex
	puts    map[string]interface{}
	putKeys map[string]*datastore.Key
	dels    map[string]*datastore.Key
	// allocated holds the puts (by kind:id) whose ID this transaction
	// generated; Commit checks them against existing rows.
	allocated map[string]bool
}

func (c *localTxStore) Get(key *datastore.Key, dst interface{}) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	col, id := keyToColAndID(key)
	kStr := col + ":" + id
	if _, ok := c.dels[kStr]; ok {
		return datastore.ErrNoSuchEntity
	}

	return c.Store.Get(c.ctx, key, dst)
}

func (c *localTxStore) GetMulti(keys []*datastore.Key, dst interface{}) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	v := reflect.ValueOf(dst)
	if v.Kind() == reflect.Ptr {
		v = v.Elem()
	}

	me := make(datastore.MultiError, len(keys))
	hasErr := false

	for i, k := range keys {
		col, id := keyToColAndID(k)
		kStr := col + ":" + id
		if _, ok := c.dels[kStr]; ok {
			me[i] = datastore.ErrNoSuchEntity
			hasErr = true
			continue
		}

		d := elemDst(v, i)
		if !d.IsValid() { // a nil []interface{} element
			me[i] = datastore.ErrInvalidEntityType
			hasErr = true
			continue
		}
		if err := c.Store.Get(c.ctx, k, d.Interface()); err != nil {
			me[i] = err
			hasErr = true
		}
	}

	if hasErr {
		return me
	}
	return nil
}

func (c *localTxStore) Put(key *datastore.Key, src interface{}) (*datastore.PendingKey, error) {
	keys, err := c.PutMulti([]*datastore.Key{key}, []interface{}{src})
	if err != nil {
		return nil, err
	}
	return keys[0], nil
}

func (c *localTxStore) PutMulti(keys []*datastore.Key, src interface{}) ([]*datastore.PendingKey, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	v := reflect.ValueOf(src)
	if v.Kind() == reflect.Ptr {
		v = v.Elem()
	}

	ret := make([]*datastore.PendingKey, len(keys))
	for i, k := range keys {
		// Allocate auto-IDs up front, like the non-transactional PutMulti.
		// The buffer below is keyed by kind+ID, so incomplete keys would all
		// collapse onto the same entry and overwrite each other. Mutating the
		// key in place also lets callers read the ID back immediately, since
		// datastore.PendingKey cannot be resolved by a non-cloud store.
		allocated := k.Name == "" && k.ID == 0
		if allocated {
			k.ID = generateID()
		}

		col, id := keyToColAndID(k)
		kStr := col + ":" + id

		if allocated {
			c.allocated[kStr] = true
		}
		c.puts[kStr] = v.Index(i).Interface()
		c.putKeys[kStr] = k
		delete(c.dels, kStr)
		ret[i] = &datastore.PendingKey{}
	}
	return ret, nil
}

func (c *localTxStore) Delete(key *datastore.Key) error {
	return c.DeleteMulti([]*datastore.Key{key})
}

func (c *localTxStore) DeleteMulti(keys []*datastore.Key) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, k := range keys {
		col, id := keyToColAndID(k)
		kStr := col + ":" + id
		c.dels[kStr] = k
		delete(c.puts, kStr)
		delete(c.putKeys, kStr)
		delete(c.allocated, kStr)
	}
	return nil
}

func (c *localTxStore) Rollback() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.puts = nil
	c.putKeys = nil
	c.dels = nil
	c.allocated = nil
	return nil
}

func (c *localTxStore) Commit() (*datastore.Commit, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Collect all namespaces used in this transaction.
	nsSet := make(map[string]bool)
	for _, k := range c.putKeys {
		nsSet[k.Namespace] = true
	}
	for _, k := range c.dels {
		nsSet[k.Namespace] = true
	}

	// Open one SQL transaction per namespace. All puts and deletes for that
	// namespace run inside it, giving us true atomicity across the whole Commit.
	type dbTx struct {
		db *sql.DB
		tx *sql.Tx
	}
	txMap := make(map[string]*dbTx)
	defer func() {
		for _, dt := range txMap {
			if dt.tx != nil {
				dt.tx.Rollback()
			}
		}
	}()

	// Pre-ensure kinds for all puts to avoid deadlocks in putMultiTx
	for kStr := range c.puts {
		k := c.putKeys[kStr]
		col, _ := keyToColAndID(k)
		db, err := c.Store.getDB(k.Namespace)
		if err != nil {
			return nil, err
		}
		if err := c.Store.ensureKind(k.Namespace, col, db); err != nil {
			return nil, err
		}
	}

	// Pre-ensure kinds for deletes as well
	for _, k := range c.dels {
		col, _ := keyToColAndID(k)
		db, err := c.Store.getDB(k.Namespace)
		if err != nil {
			return nil, err
		}
		if err := c.Store.ensureKind(k.Namespace, col, db); err != nil {
			return nil, err
		}
	}

	// Build the puts' property lists, grouped by namespace, before opening
	// any SQL transaction: Save() runs model hooks (dsorm's BeforeSave) that
	// may read the store, whose single connection a transaction would hold.
	type putBatch struct {
		keys []*datastore.Key
		pls  []datastore.PropertyList
	}
	putBatches := make(map[string]*putBatch)
	for kStr, src := range c.puts {
		k := c.putKeys[kStr]
		pl, err := toPropertyList(src)
		if err != nil {
			return nil, err
		}
		pb := putBatches[k.Namespace]
		if pb == nil {
			pb = &putBatch{}
			putBatches[k.Namespace] = pb
		}
		pb.keys = append(pb.keys, k)
		pb.pls = append(pb.pls, pl)
	}

	for ns := range nsSet {
		db, err := c.Store.getDB(ns)
		if err != nil {
			return nil, err
		}
		tx, err := db.BeginTx(c.ctx, nil)
		if err != nil {
			return nil, err
		}
		txMap[ns] = &dbTx{db: db, tx: tx}
	}

	// An allocated ID that already has a row was also picked by another
	// process. Its ID is already loaded into the caller's model, so it
	// cannot be swapped here: fail the commit as contention instead of
	// overwriting that entity (RunInTransaction retries with fresh IDs).
	type nsCol struct{ ns, col string }
	allocByKind := make(map[nsCol][]*datastore.Key)
	for kStr := range c.allocated {
		k := c.putKeys[kStr]
		allocByKind[nsCol{k.Namespace, k.Kind}] = append(allocByKind[nsCol{k.Namespace, k.Kind}], k)
	}
	for nc, keys := range allocByKind {
		taken, err := takenIDs(txMap[nc.ns].tx, nc.col, keys)
		if err != nil {
			return nil, err
		}
		if len(taken) > 0 {
			return nil, datastore.ErrConcurrentTransaction
		}
	}

	// Execute puts inside their namespace transactions.
	for ns, pb := range putBatches {
		if err := putMultiTx(txMap[ns].tx, pb.keys, pb.pls); err != nil {
			return nil, err
		}
	}

	// Execute deletes inside their namespace transactions.
	if len(c.dels) > 0 {
		type nsBatch struct {
			keys []*datastore.Key
		}
		nsBatches := make(map[string]*nsBatch)
		for _, k := range c.dels {
			nb := nsBatches[k.Namespace]
			if nb == nil {
				nb = &nsBatch{}
				nsBatches[k.Namespace] = nb
			}
			nb.keys = append(nb.keys, k)
		}
		for ns, nb := range nsBatches {
			tx := txMap[ns].tx
			if err := deleteMultiTx(tx, nb.keys); err != nil {
				return nil, err
			}
		}
	}

	// Commit all SQL transactions.
	for _, dt := range txMap {
		if err := dt.tx.Commit(); err != nil {
			return nil, err
		}
		dt.tx = nil // prevent deferred Rollback
	}

	c.puts = nil
	c.putKeys = nil
	c.dels = nil
	c.allocated = nil
	return &datastore.Commit{}, nil
}

// putMultiTx executes the put logic for a slice of keys/property lists inside an
// existing SQL transaction. It mirrors PutMulti but without opening a new tx.
func putMultiTx(tx *sql.Tx, keys []*datastore.Key, pls []datastore.PropertyList) error {
	for i, k := range keys {
		col, id := keyToColAndID(k)
		propsTable := col + "_props"
		parentKey := getParentKeyStr(k)
		pl := pls[i]

		// Kinds are ensured before the transaction starts in Commit().

		// Delete old props.
		if _, err := tx.Exec(fmt.Sprintf(`DELETE FROM %q WHERE key = ?`, propsTable), id); err != nil {
			return err
		}
		// Upsert main row.
		if _, err := tx.Exec(fmt.Sprintf(`INSERT OR REPLACE INTO %q (key, parent_key) VALUES (?, ?)`, col), id, parentKey); err != nil {
			return err
		}
		// Insert property rows (including synthetic flattened index rows for
		// embedded entity subfields).
		for _, r := range buildPropRows(pl) {
			if _, err := tx.Exec(
				fmt.Sprintf(`INSERT OR REPLACE INTO %q (key, name, ord, value, no_index, data_type, synthetic) VALUES (?, ?, ?, ?, ?, ?, ?)`, propsTable),
				id, r.name, r.ord, r.value, r.noIndex, r.dataType, r.synthetic,
			); err != nil {
				return err
			}
		}
	}
	return nil
}

// deleteMultiTx executes the delete logic for a slice of keys inside an
// existing SQL transaction.
func deleteMultiTx(tx *sql.Tx, keys []*datastore.Key) error {
	for _, k := range keys {
		col, id := keyToColAndID(k)
		if _, err := tx.Exec(fmt.Sprintf(`DELETE FROM %q WHERE key = ?`, col+"_props"), id); err != nil {
			return err
		}
		if _, err := tx.Exec(fmt.Sprintf(`DELETE FROM %q WHERE key = ?`, col), id); err != nil {
			return err
		}
	}
	return nil
}
