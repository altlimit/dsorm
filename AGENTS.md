# dsorm — AI Agent Guide

## Overview

`dsorm` is a Go ORM wrapping Google Cloud Datastore. It provides:
- Auto key management via struct tags
- Transparent caching (Memory, Redis, Memcache)
- Lifecycle hooks (BeforeSave, AfterSave, OnLoad, BeforeDelete, AfterDelete)
- Field encryption and JSON marshaling via `model` tag options
- Schema evolution: unknown stored properties load, are kept on `Base` (`ExtraProperties`), and are written back on Put
- SQLite backend — build local/embedded apps or develop offline using the same datastore API
- Generic helper functions `Query[T]` and `GetMulti[T]`

## Project Structure

```
dsorm/
├── orm.go          # Core client, CRUD, transactions, generic helpers
├── extra.go        # Extra (unmapped) properties: load tolerance, write-back, accessors
├── query.go        # QueryBuilder API
├── localcache.go   # In-process (L1) query result cache
├── version.go      # Query cache generation counters, request scope, prefetch
├── orm_test.go     # All tests
├── ds/
│   ├── store.go      # Store/TransactionStore/Iterator interfaces
│   ├── client.go     # ds.Client (caching layer)
│   ├── cloud_store.go # Cloud Datastore adapter
│   ├── ds.go         # Shared utilities
│   └── local/
│       └── local.go  # SQLite adapter (separate package, optional dependency)
├── cache/
│   ├── cache.go      # Application-level Cache interface, New(), Load/Save, RateLimit
│   ├── memory/       # In-memory LRU backend
│   ├── redis/        # Redis/Valkey backend
│   └── memcache/     # AppEngine Memcache backend
└── internal/         # encryption, structtag, util
```

## Model Definition

Every model embeds `dsorm.Base` and uses struct tags:

```go
type User struct {
    dsorm.Base
    ID        string            `model:"id"`                        // Key name (auto-excluded from datastore)
    Namespace string            `model:"ns"`                        // Key namespace (auto-excluded)
    Parent    *datastore.Key    `model:"parent"`                    // Key parent (auto-excluded)
    CreatedAt time.Time         `model:"created"`                   // Auto-set on first save
    UpdatedAt time.Time         `model:"modified"`                  // Auto-set on every save
    Email     string            `datastore:"email"`                 // Indexed property
    Bio       string            `datastore:"bio,noindex"`           // Not indexed
    Ignored   string            `datastore:"-"`                     // Excluded from datastore
    Secret    string            `model:"secret,encrypt"`            // Encrypted JSON property (auto-excluded)
    Profile   map[string]string `model:"profile,marshal" datastore:"-"`  // JSON-marshaled (datastore:"-" needed for maps)
    Tags      []string          `datastore:"tag"`                   // Multi-valued (indexed per element)
}
```

### Tag Reference

| Tag | Purpose | Example |
|-----|---------|---------|
| `model:"id"` | Maps field to datastore key ID/Name. Auto-excluded from datastore properties. | `ID string \`model:"id"\`` |
| `model:"parent"` | Maps to key's parent. Auto-excluded. Can be `*datastore.Key` or `*ParentModel` | `Parent *datastore.Key \`model:"parent"\`` |
| `model:"ns"` | Maps to key's namespace. Auto-excluded. | `NS string \`model:"ns"\`` |
| `model:"id,store"` | Maps to key ID AND stores in datastore properties | `ID string \`model:"id,store"\`` |
| `model:"created"` | Auto-set `time.Time` on first Put | `CreatedAt time.Time \`model:"created"\`` |
| `model:"modified"` | Auto-set `time.Time` on every Put | `UpdatedAt time.Time \`model:"modified"\`` |
| `model:"name,marshal"` | JSON-marshal to a datastore property. Auto-excluded from SaveStruct. | `Data map[string]string \`model:"data,marshal"\`` |
| `model:"name,encrypt"` | JSON-marshal + encrypt (implies marshal). Auto-excluded. | `Secret string \`model:"secret,encrypt"\`` |
| `datastore:"name"` | Standard datastore property name | `Email string \`datastore:"email"\`` |
| `datastore:"-"` | Exclude from datastore | `Temp string \`datastore:"-"\`` |
| `datastore:",noindex"` | Store but don't index | `Bio string \`datastore:",noindex"\`` |

> **Note:** Fields tagged with `model:"id"`, `model:"ns"`, and `model:"parent"` are automatically excluded from datastore storage — no need for `datastore:"-"`. Use `,store` (e.g., `model:"id,store"`) to opt-in. For `model:"...,marshal"` and `model:"...,encrypt"`, auto-exclusion works for simple types (`string`, `int64`), but fields with types unsupported by `datastore.SaveStruct` (e.g., `map`, custom structs) still require `datastore:"-"`.

### Parent as Struct

You can use a struct pointer instead of `*datastore.Key` for parent:

```go
type ParentModel struct {
    dsorm.Base
    ID string `model:"id"`
}

type ChildModel struct {
    dsorm.Base
    ID     string       `model:"id"`
    Parent *ParentModel `model:"parent" datastore:"-"`
}
```

### Schema Evolution: Extra Properties

A stored entity can have properties the model has no field for: a field was removed or renamed, or another service or app version wrote it. dsorm still loads the entity. It keeps those properties on the model and **writes them back unchanged on the next Put**, so saving with an older or newer version of the model doesn't delete data it doesn't know about.

```go
p, ok := user.ExtraProperty("old_email")  // datastore.Property, found?
all := user.ExtraProperties()             // copy of every extra property
user.DropExtraProperties("old_email")     // deleted from the entity on the next Put
user.DropAllExtraProperties()

// Expando-style: store a property without a model field. It can be queried
// by name with FilterField unless NoIndex is set.
err := user.SetExtraProperty(datastore.Property{Name: "beta", Value: true})
```

Migrate a renamed field in `OnLoad`:

```go
func (u *User) OnLoad(ctx context.Context) error {
    if p, ok := u.ExtraProperty("old_email"); ok && u.Email == "" {
        u.Email, _ = p.Value.(string)
        u.DropExtraProperties("old_email") // removed on the next Put
    }
    return nil
}
```

- A multi-valued property is a single entry whose `Value` is `[]interface{}`. `NoIndex` is kept as stored.
- `SetExtraProperty` refuses names the model maps: fields, and `model:"id"`, `"parent"`, `"ns"`, `marshal` and `encrypt` names. For a model that hasn't been through a client call yet, this check runs at Put instead. Values must be `nil`, `int64`, `bool`, `string`, `float64`, `[]byte`, `time.Time`, `datastore.GeoPoint`, `*datastore.Key`, `*datastore.Entity`, or `[]interface{}` of those.
- Extra values are stored as given: they don't go through model types, hooks, or `marshal`/`encrypt`. Keep sensitive data in an `encrypt` field.
- Only *unknown* names are tolerated. A property whose field changed type (e.g. `int64` → `string`) still fails the load with a type-mismatch error, and so does an unknown sub-field inside a nested (non-flattened) struct.
- A stored property named like a `model:"parent"`/`"id"`/`"ns"` field that the model does not store is ignored on load and not written back.
- **Marshaled struct fields** (`model:"x,marshal"` / `encrypt` on a struct or pointer to struct): JSON object keys the struct doesn't declare are written back on the next Put too, after the struct's own keys. A key differing only in case from a declared one is the struct's own (encoding/json matches case-insensitively). Setting a pointer field to `nil` clears it, carried keys included. Not carried on their own: keys nested below the top level and the keys of slice elements (see `dsorm.Unknown` below), and types with their own `MarshalJSON`/`UnmarshalJSON`. A map keeps every key anyway. A stored JSON `null` loads as the field's zero value.
  - Removing a field from the struct does **not** remove its key from stored blobs: the key is now unknown, so it is carried. To retire keys, name them on a blank field of the struct type; each record loses them the next time it is saved. In a codebase where two builds share the data, ship the drop in a later release than the field's removal, once no running build still reads or writes the key: a build that still has the field would see its value vanish.

    ```go
    type ShippingConfig struct {
        _ struct{} `dsorm:"drop=legacy_mode,old_flag"` // retired keys, removed on save
        AutoShipWired bool `json:"auto_ship_wired"`
    }
    ```

    `dsorm:"nocarry"` instead turns carry-over off for the type: a save writes only the keys the struct declares. A malformed `dsorm` tag (an unknown option, or dropping a key the struct declares) makes Get and Put of models using the type return an error.
  - **List items and nested structs.** Carry-over on its own only reaches a blob's top level. To keep undeclared keys at any depth (list items, nested structs, `map[string]` values), give the struct an exported `dsorm.Unknown` field tagged `json:"-"`:

    ```go
    type LineItem struct {
        Ext       dsorm.Unknown `json:"-"` // this item's undeclared keys
        ProductID int64         `json:"product_id"`
        Qty       int           `json:"qty"`
    }
    ```

    Loading fills each struct's `Unknown` with the keys its type doesn't declare, and saving writes them back into that struct's object. The keys live in the Go value, so they follow an item that is reordered, kept or deleted, and a new item has none; copy the field to carry them into a value built afresh (e.g. from a request body). `Ext.Keys()` and `Ext.Get(key)` read them; `Ext = dsorm.Unknown{}` discards them. Keys the struct declares or drops are never written from an `Unknown`, so a copy from another type can't duplicate a key. `Unknown` is comparable, so `==` on the struct still compiles (values with different unknown keys are unequal). Tag it `datastore:"-"` too if the struct is also saved as a plain datastore field. A struct with an `Unknown` field keeps its top-level keys there instead of on `Base`. Misuse (no `json:"-"`, unexported, two `Unknown` fields, one reached through an embedded pointer, or combined with `nocarry`) makes Get and Put return an error. Types without an `Unknown` field anywhere inside cost nothing extra.

## Client Initialization

```go
// Auto-detect cache (AppEngine→Memcache, REDIS_ADDR→Redis, default→Memory)
client, err := dsorm.New(ctx)

// With options
client, err := dsorm.New(ctx,
    dsorm.WithProjectID("my-project"),
    dsorm.WithEncryptionKey([]byte("32-byte-key-here................")),
)

// With local SQLite store (same API, no cloud dependency)
// NewStore accepts a DIRECTORY path, not a database file path.
// It creates separate .db files per namespace inside this directory.
localStore := local.NewStore("/tmp/myapp")  // import "github.com/altlimit/dsorm/ds/local"
client, err := dsorm.New(ctx, dsorm.WithStore(localStore))

// Close the client when done (closes underlying store connections)
defer client.Close()
```

## CRUD Operations

```go
// Put (create or update)
user := &User{ID: "alice", Email: "alice@example.com"}
err := client.Put(ctx, user)

// Get
fetched := &User{ID: "alice"}
err := client.Get(ctx, fetched)

// PutMulti
users := []*User{{ID: "a"}, {ID: "b"}}
err := client.PutMulti(ctx, users)

// GetMulti
toFetch := []*User{{ID: "a"}, {ID: "b"}}
err := client.GetMulti(ctx, toFetch)

// Delete
err := client.Delete(ctx, user)

// DeleteMulti
err := client.DeleteMulti(ctx, users)
```

### Generic Helpers

```go
// Query[T] — type-safe query with automatic pagination
q := dsorm.NewQuery("User").FilterField("email", "=", "alice@example.com")
users, nextCursor, err := dsorm.Query[*User](ctx, client, q, "")

// GetMulti[T] — fetch by IDs (string, int64, int, *datastore.Key, or structs)
users, err := dsorm.GetMulti[*User](ctx, client, []string{"alice", "bob"})
users, err := dsorm.GetMulti[*User](ctx, client, []int64{1, 2, 3})
```

## QueryBuilder API

Use `dsorm.NewQuery()` (not `datastore.NewQuery`):

```go
q := dsorm.NewQuery("User").
    FilterField("email", "=", "alice@example.com").  // Equality
    FilterField("score", ">", 50).                   // Inequality: >, >=, <, <=
    FilterField("tag", "in", []interface{}{"go", "rust"}). // IN filter
    Order("score").                                   // Ascending
    Order("-created").                                // Descending (prefix with -)
    Limit(10).                                        // Max results
    Offset(5).                                        // Skip first N
    Namespace("tenant-1").                            // Namespace scoping
    Ancestor(parentKey)                               // Ancestor scoping

results, cursor, err := dsorm.Query[*User](ctx, client, q, "")

// Pagination — pass cursor from previous query
page2, cursor2, err := dsorm.Query[*User](ctx, client, q, cursor)
```

## Transactions

```go
_, err := client.Transact(ctx, func(tx *dsorm.Transaction) error {
    user := &User{ID: "alice"}
    if err := tx.Get(user); err != nil {
        return err
    }
    user.Email = "new@example.com"
    return tx.Put(user)
})

// Multi operations in transactions
_, err := client.Transact(ctx, func(tx *dsorm.Transaction) error {
    // tx.PutMulti, tx.GetMulti, tx.Delete, tx.DeleteMulti all available
    return tx.PutMulti(users)
})
```

## Lifecycle Hooks

Implement any of these interfaces on your model:

```go
type BeforeSave interface {
    BeforeSave(ctx context.Context, old Model) error  // old is nil on create
}
type AfterSave interface {
    AfterSave(ctx context.Context, old Model) error
}
type BeforeDelete interface {
    BeforeDelete(ctx context.Context) error
}
type AfterDelete interface {
    AfterDelete(ctx context.Context) error
}
type OnLoad interface {
    OnLoad(ctx context.Context) error  // Called after Get/GetMulti
}
```

## Cache Utility

The `cache` package (`github.com/altlimit/dsorm/cache`) wraps any `ds.Cache` backend into a convenient application-level API with single-key operations, atomic increment, typed JSON helpers, and rate limiting.

```go
import (
    dscache "github.com/altlimit/dsorm/cache"
    "github.com/altlimit/dsorm/cache/memory"
    "github.com/altlimit/dsorm/cache/redis"
)

// Wrap any ds.Cache backend
c := dscache.New(memory.NewCache())
// or with Redis
redisCache, _ := redis.NewCache("localhost:6379")
c = dscache.New(redisCache)
```

### Single-Key Operations

```go
err := c.Set(ctx, "user:alice", []byte(`{"name":"Alice"}`), 5*time.Minute)
item, err := c.Get(ctx, "user:alice")  // returns *ds.Item; ds.ErrCacheMiss if missing
err = c.Delete(ctx, "user:alice")
count, err := c.Increment(ctx, "views", 1, 24*time.Hour)  // atomic; creates key if missing
```

### Typed JSON Helpers (Generics)

```go
type Profile struct { Name string; Score int }
err := dscache.Save(ctx, c, "profile:alice", Profile{Name: "Alice", Score: 42}, time.Hour)
profile, err := dscache.Load[Profile](ctx, c, "profile:alice")
```

### Rate Limiting

```go
result, err := c.RateLimit(ctx, "api:user:alice", 100, time.Minute)
if !result.Allowed {
    // result.Remaining == 0, result.ResetAt tells when the window resets
}
```

### Unwrap

Access the underlying `ds.Cache` for batch operations:

```go
raw := c.Unwrap() // returns ds.Cache
```

## SQLite Backend

The SQLite store (`local.NewStore`) is a high-performance alternative to Cloud Datastore, suitable for local/embedded applications or offline development. It implements the full `ds.Store` interface:
- CRUD, queries with filters/ordering/pagination
- Transactions
- Namespace isolation (separate DB files per namespace)
- Slice property indexing (each element indexed separately)

```go
// Same API, no cloud dependency
// NewStore accepts a DIRECTORY path, not a database file path.
// It creates separate .db files per namespace inside this directory.
store := local.NewStore("/tmp/dev")   // import "github.com/altlimit/dsorm/ds/local"
client, err := dsorm.New(ctx, dsorm.WithStore(store))
defer client.Close()
```

## Environment Variables

| Variable | Purpose |
|----------|---------|
| `DATASTORE_PROJECT_ID` | Project ID for Cloud Datastore |
| `GOOGLE_CLOUD_PROJECT` | Fallback project ID |
| `DATASTORE_EMULATOR_HOST` | Point to local emulator |
| `DATASTORE_ENCRYPTION_KEY` | Fallback encryption key |
| `REDIS_ADDR` | Redis address for caching |

## Testing

Run all tests (requires Docker Compose for emulator + Redis):

```bash
cd test && docker compose up -d
cd .. && go test -v ./...
```

The Redis backend also has cluster-mode tests (`cache/redis/cluster_test.go`),
run when `REDIS_CLUSTER_ADDR` points at a cluster node; the file shows how to
start a one-node cluster. Keep them passing: a cluster client refuses any single
command whose keys hash to different slots, so a multi-key operation must be
sent as one command per key through `DoMulti`, never as one `MGET` or `DEL`.
