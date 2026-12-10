package dsorm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/datastore"
	"github.com/altlimit/dsorm/cache"
	"github.com/altlimit/dsorm/cache/cloudflare"
	"github.com/altlimit/dsorm/cache/memcache"
	"github.com/altlimit/dsorm/cache/memory"
	"github.com/altlimit/dsorm/cache/redis"
	ds "github.com/altlimit/dsorm/ds"
	"github.com/altlimit/dsorm/internal/encryption"
	"github.com/altlimit/dsorm/internal/structtag"
	"github.com/altlimit/dsorm/internal/util"
	"google.golang.org/api/iterator"
	"google.golang.org/appengine/v2"
)

type (
	// Model is the interface that all dsorm-managed structs must implement.
	// Embed [Base] in your struct to get a default implementation.
	Model interface {
		// IsNew reports whether the entity has not yet been loaded from the datastore.
		IsNew() bool
		// Key returns the datastore key for this entity, or nil if not yet assigned.
		Key() *datastore.Key
	}

	modeler interface {
		initModel(context.Context, any) error
		setInitProps([]datastore.Property)
		getInitProps() []datastore.Property
		setExtraProps([]datastore.Property)
		getExtraProps() []datastore.Property
		setBlobCarry(map[string][]byte)
		getBlobCarry() map[string][]byte
	}

	// OnLoad is an optional interface that a model can implement to run
	// custom logic immediately after the entity is loaded from the datastore.
	// It is called after all properties have been deserialized and decrypted.
	OnLoad interface {
		OnLoad(context.Context) error
	}

	// BeforeSave is an optional interface that a model can implement to run
	// validation or transformation logic before the entity is written to the
	// datastore. The Model parameter contains the previously saved state of
	// the entity (nil for new entities), allowing comparison between old and
	// new values.
	BeforeSave interface {
		BeforeSave(context.Context, Model) error
	}

	// BeforeDelete is an optional interface that a model can implement to run
	// cleanup or validation logic before the entity is deleted from the datastore.
	BeforeDelete interface {
		BeforeDelete(context.Context) error
	}

	// AfterDelete is an optional interface that a model can implement to run
	// side-effect logic (e.g. cache invalidation, cascading deletes) after the
	// entity has been successfully deleted from the datastore.
	AfterDelete interface {
		AfterDelete(context.Context) error
	}

	// AfterSave is an optional interface that a model can implement to run
	// side-effect logic after the entity has been successfully written to the
	// datastore. The Model parameter contains the previously saved state
	// (nil for new entities), enabling change-detection workflows such as
	// audit logging or sending notifications.
	AfterSave interface {
		AfterSave(context.Context, Model) error
	}

	// Base provides a default implementation of the [Model] interface along
	// with datastore.PropertyLoadSaver and datastore.KeyLoader. Embed this
	// struct in your model to gain automatic key mapping, property
	// marshaling/encryption, lifecycle hooks, and change tracking.
	//
	// Fields are configured via the "model" struct tag:
	//
	//	model:"id"                  — maps the field as the entity's datastore key ID (string or int64)
	//	model:"parent"              — maps the field as the entity's parent key
	//	model:"ns"                  — maps the field as the entity's namespace
	//	model:"created"             — auto-set to UTC now on first save
	//	model:"modified"            — auto-set to UTC now on every save
	//	model:"<name>,marshal"      — JSON-marshal the field into a single datastore property
	//	model:"<name>,encrypt"      — JSON-marshal and AES-encrypt the field
	//
	// Stored properties the model has no field for do not fail the load: they
	// are kept as extra properties and written back on the next Put. See
	// [Base.ExtraProperties].
	Base struct {
		key *datastore.Key `datastore:"-" json:"-"`

		initProps []datastore.Property `datastore:"-"`
		extra     []datastore.Property `datastore:"-"`
		// blobCarry holds, per marshal/encrypt property, the top-level keys of
		// its stored JSON object that the field's struct type doesn't declare,
		// rendered as `"k":v` pairs (see blobextra.go).
		blobCarry map[string][]byte `datastore:"-"`
		entity    any               `datastore:"-"`
		ctx       context.Context   `datastore:"-"`
	}
)

func (b *Base) initModel(ctx context.Context, e any) error {
	b.ctx = ctx
	if b.entity == nil {
		b.entity = e
	}
	if b.key != nil {
		if kl, ok := e.(datastore.KeyLoader); ok {
			if err := kl.LoadKey(b.key); err != nil {
				return err
			}
		}
	}
	return nil
}

// Key returns the datastore key for this entity. The key is populated
// automatically when the entity is loaded from the datastore or after
// a successful Put operation.
func (b *Base) Key() *datastore.Key {
	return b.key
}

// initHelpers
func initModel(ctx context.Context, v any) error {
	if m, ok := v.(modeler); ok {
		return m.initModel(ctx, v)
	}
	return nil
}

func reconstructOldModel(ctx context.Context, val any, k *datastore.Key) (Model, error) {
	if m, ok := val.(Model); ok && !m.IsNew() {
		if pg, ok := val.(modeler); ok {
			initProps := pg.getInitProps()
			if len(initProps) > 0 {
				oldVal := reflect.New(reflect.ValueOf(val).Elem().Type()).Interface()
				if oldM, ok := oldVal.(Model); ok {
					if err := loadModel(ctx, oldVal, initProps); err != nil {
						return nil, err
					}
					if om, ok := oldVal.(modeler); ok {
						if err := om.initModel(ctx, oldVal); err != nil {
							return nil, err
						}
					}
					// LoadKey as well to ensure full state
					if kl, ok := oldVal.(datastore.KeyLoader); ok {
						if err := kl.LoadKey(k); err != nil {
							return nil, err
						}
					}
					return oldM, nil
				}
			}
		}
	}
	return nil, nil
}

// Load implements datastore.PropertyLoadSaver.
func (b *Base) Load(ps []datastore.Property) error {
	err := loadModel(b.ctx, b.entity, ps)
	if err != nil {
		return err
	}
	if ol, ok := b.entity.(OnLoad); ok {
		return ol.OnLoad(b.ctx)
	}
	return nil
}

// Save implements datastore.PropertyLoadSaver.
func (b *Base) Save() ([]datastore.Property, error) {
	if bs, ok := b.entity.(BeforeSave); ok {
		val := reflect.New(reflect.ValueOf(b.entity).Elem().Type()).Interface()
		ctx := b.ctx
		if err := initModel(ctx, val); err != nil {
			return nil, err
		}
		if len(b.initProps) > 0 {
			if err := loadModel(ctx, val, b.initProps); err != nil {
				return nil, err
			}
			if v, ok := val.(datastore.KeyLoader); ok {
				if err := v.LoadKey(b.key); err != nil {
					return nil, err
				}
			}
		}
		if err := bs.BeforeSave(ctx, val.(Model)); err != nil {
			return nil, err
		}
	}
	return saveModel(b.ctx, b.entity)
}

// LoadKey implements datastore.KeyLoader.
func (b *Base) LoadKey(k *datastore.Key) error {
	b.key = k
	t := reflect.TypeOf(b.entity)
	v := reflect.ValueOf(b.entity)
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
		v = v.Elem()
	}

	info := getTypeInfo(t)

	// ID
	if info.idField != nil {
		vv := v.Field(info.idField.Index)
		var val reflect.Value
		switch vv.Kind() {
		case reflect.String:
			val = reflect.ValueOf(k.Name)
		case reflect.Int64:
			val = reflect.ValueOf(k.ID)
		}
		vv.Set(val)
	}

	// Parent
	if info.parentField != nil {
		vv := v.Field(info.parentField.Index)
		if p, ok := vv.Interface().(*datastore.Key); ok {
			if p != nil && p.Namespace != "" {
				k.Namespace = p.Namespace
			}
			vv.Set(reflect.ValueOf(k.Parent))
		} else if k.Parent != nil && vv.Kind() == reflect.Ptr && vv.Type().Elem().Kind() == reflect.Struct {
			if vv.IsNil() {
				vv.Set(reflect.New(vv.Type().Elem()))
			}
			if vv.IsNil() {
				vv.Set(reflect.New(vv.Type().Elem()))
			}
			if err := initModel(b.ctx, vv.Interface()); err != nil {
				return err
			}
			if kl, ok := vv.Interface().(datastore.KeyLoader); ok {
				if err := kl.LoadKey(k.Parent); err != nil {
					return err
				}
			}
		}
	}

	// NS
	if info.nsField != nil {
		if k.Namespace != "" {
			vv := v.Field(info.nsField.Index)
			var val reflect.Value
			switch vv.Kind() {
			case reflect.String:
				val = reflect.ValueOf(k.Namespace)
			case reflect.Int64:
				n, err := strconv.ParseInt(k.Namespace, 10, 64)
				if err != nil {
					return err
				}
				val = reflect.ValueOf(n)
			}
			vv.Set(val)
		}
	}
	return nil
}

// setInitProps stores initial properties for change tracking access.
func (b *Base) setInitProps(props []datastore.Property) {
	b.initProps = props
}

func (b *Base) getInitProps() []datastore.Property {
	return b.initProps
}

// IsNew reports whether the entity has not yet been loaded from the datastore.
// It returns true for freshly constructed structs that have never been Get'd.
func (b *Base) IsNew() bool {
	return len(b.initProps) == 0
}

func loadModel(ctx context.Context, e any, ps []datastore.Property) error {
	if m, ok := e.(modeler); ok {
		m.setInitProps(ps)
	}
	t := reflect.TypeOf(e)
	v := reflect.ValueOf(e)
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
		v = v.Elem()
	}

	info := getTypeInfo(t)
	fields := info.marshalFields
	var props, extra []datastore.Property
	var blobCarry map[string][]byte

	for _, p := range ps {
		if field, ok := fields[p.Name]; ok {
			vv := v.Field(field.Index)
			vt := vv.Type()
			if vt.Kind() == reflect.Ptr {
				vt = vt.Elem()
			}
			val := p.Value
			// Decrypt if needed
			if field.Encrypt {
				if enc, ok := val.(string); ok {
					secret := encryptionSecret(ctx)
					if len(secret) == 0 {
						return fmt.Errorf("datastore.loadModel: encryption key missing")
					}
					var err error
					if val, err = encryption.Decrypt(secret, enc); err != nil {
						return err
					}
				}
			}
			raw := []byte(val.(string))
			i := reflect.New(vt).Interface()
			if err := json.Unmarshal(raw, &i); err != nil {
				return err
			}
			if err := checkBlobType(vt); err != nil { // a malformed dsorm tag or Unknown field
				return err
			}
			// Undeclared top-level keys are kept on Base, unless the struct
			// holds its own in a dsorm.Unknown field (filled below).
			if known, _ := blobKnownKeys(vt); known != nil && !hasOwnUnknown(vt) {
				if carry := unknownBlobMembers(raw, known); carry != nil {
					if blobCarry == nil {
						blobCarry = make(map[string][]byte)
					}
					blobCarry[p.Name] = carry
				}
			}
			nv := reflect.ValueOf(i)
			if nv.IsValid() {
				loadUnknowns(raw, nv)
			}
			if !nv.IsValid() {
				// A stored JSON null: the field's zero value.
				vv.Set(reflect.Zero(vv.Type()))
				continue
			}
			if nv.Kind() == reflect.Ptr && vv.Kind() != reflect.Ptr {
				nv = nv.Elem()
			}
			vv.Set(nv)
			continue
		}
		switch info.classify(t, p) {
		case propExtra:
			extra = append(extra, p)
		case propOwned:
			// Claimed by a model tag but not stored as a field (e.g. a
			// datastore:"-" parent): the model says not to store it.
		default:
			props = append(props, p)
		}
	}
	if m, ok := e.(modeler); ok {
		m.setExtraProps(extra)
		m.setBlobCarry(blobCarry)
	}

	return datastore.LoadStruct(e, props)
}

func saveModel(ctx context.Context, e any) ([]datastore.Property, error) {
	t := reflect.TypeOf(e)
	v := reflect.ValueOf(e)
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
		v = v.Elem()
	}
	now := time.Now().UTC()
	m, ok := e.(Model)

	info := getTypeInfo(t)

	// Created/Modified
	if info.createdField != nil {
		if ok && m.IsNew() {
			vv := v.Field(info.createdField.Index)
			vv.Set(reflect.ValueOf(now))
		}
	}
	if info.modifiedField != nil {
		if ok {
			vv := v.Field(info.modifiedField.Index)
			vv.Set(reflect.ValueOf(now))
		}
	}

	return snapshotProps(ctx, e)
}

// snapshotProps serializes e into datastore properties WITHOUT mutating the
// created/modified timestamp fields. saveModel uses it after stamping
// timestamps; markPersisted uses it to capture post-Put state into initProps
// (where re-stamping created/modified on the live struct would be incorrect).
func snapshotProps(ctx context.Context, e any) ([]datastore.Property, error) {
	t := reflect.TypeOf(e)
	v := reflect.ValueOf(e)
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
		v = v.Elem()
	}
	info := getTypeInfo(t)

	props, err := datastore.SaveStruct(e)
	if err != nil {
		return nil, err
	}

	// Filter out excluded properties (id, ns, parent, marshal, encrypt fields).
	// Unsupported types (maps, custom structs) must have datastore:"-" so
	// SaveStruct skips them. Simple types (string, int64) still produce
	// zero-value properties that we filter here.
	if len(info.excludeProps) > 0 {
		filtered := props[:0]
		for _, p := range props {
			if !info.excludeProps[p.Name] {
				filtered = append(filtered, p)
			}
		}
		props = filtered
	}

	// Append marshaled/encrypted properties, with the keys of the loaded JSON
	// object this version of the struct doesn't declare (see blobextra.go).
	var blobCarry map[string][]byte
	if m, ok := e.(modeler); ok {
		blobCarry = m.getBlobCarry()
	}
	for _, fi := range info.marshalFieldsList {
		vv := v.Field(fi.Index)
		if err := checkBlobType(vv.Type()); err != nil { // a malformed dsorm tag or Unknown field
			return nil, err
		}
		carry := blobCarry[fi.Name]
		// A nil pointer clears the field, carried keys and all. A zero struct
		// value is still written when it has keys to carry.
		if vv.IsZero() && (len(carry) == 0 || vv.Kind() == reflect.Ptr) {
			continue
		}
		props, err = appendMarshaledProp(ctx, props, fi.Name, vv, fi.Encrypt, carry)
		if err != nil {
			return nil, err
		}
	}

	// Write back the properties the model has no field for. A name the model
	// maps only gets here through SetExtraProperty on a model that had not
	// been through a client call yet; refuse it rather than store the
	// property twice.
	if m, ok := e.(modeler); ok {
		for _, p := range m.getExtraProps() {
			if err := checkExtraName(t, p); err != nil {
				return nil, fmt.Errorf("dsorm: extra property: %w", err)
			}
			props = append(props, p)
		}
	}
	return props, nil
}

// markPersisted snapshots the just-saved entity into its initProps so that a
// subsequent Put of the same in-memory struct is diffed as an update rather
// than re-counted as a create (IsNew reports false afterwards). It must be
// called AFTER any AfterSave hook so a genuine first create still observes
// old == nil. A no-op for values that do not implement modeler.
func markPersisted(ctx context.Context, val any) error {
	m, ok := val.(modeler)
	if !ok {
		return nil
	}
	props, err := snapshotProps(ctx, val)
	if err != nil {
		return err
	}
	m.setInitProps(props)
	return nil
}

func appendMarshaledProp(ctx context.Context, props []datastore.Property, tag string, vv reflect.Value, shouldEncrypt bool, carry []byte) ([]datastore.Property, error) {
	b, err := json.Marshal(vv.Interface())
	if err != nil {
		return nil, err
	}
	if hasUnknowns(vv) {
		b = spliceUnknowns(make([]byte, 0, len(b)+256), b, vv)
	}
	b = appendBlobKeys(b, carry)
	prop := datastore.Property{
		Name:    tag,
		NoIndex: true,
	}
	val := string(b)

	if shouldEncrypt {
		secret := encryptionSecret(ctx)
		if len(secret) == 0 {
			return nil, fmt.Errorf("datastore.saveModel: encryption key missing")
		}

		enc, err := encryption.Encrypt(secret, val)
		if err != nil {
			return nil, err
		}
		val = enc
	}
	prop.Value = val
	props = append(props, prop)
	return props, nil
}

// Client wraps datastore and cache operations.
type Client struct {
	client        *ds.Client
	encKey        []byte
	appCache      cache.Cache
	queryCache    bool
	queryCacheTTL time.Duration
	onErrorFn     OnErrorFunc
	cacheOnce     sync.Once
	localVersions sync.Map // prevents stale cache on kind_v eviction
	localCache    *localCache
}

// onError reports an internal non-fatal error (e.g. a failed query cache
// invalidation) to the handler set with [WithOnErrorFunc], falling back to
// log.Println.
func (c *Client) onError(ctx context.Context, err error) {
	if err == nil {
		return
	}
	if c.onErrorFn != nil {
		c.onErrorFn(ctx, err)
		return
	}
	log.Println(err)
}

// Cache returns an application-level cache.Cache for general-purpose
// caching operations (Get, Set, Delete, Load, Save, RateLimit, etc).
//
// The wrapper is built once and is safe for concurrent use. When the client
// was created with [WithNoCache] there is no backend, and the returned Cache's
// operations act on a nil backend — check [Client.HasCache] first if the
// caching backend is optional in your deployment.
func (c *Client) Cache() cache.Cache {
	c.cacheOnce.Do(func() {
		if c.appCache == nil {
			c.appCache = cache.New(c.client.Cacher())
		}
		if c.localCache != nil {
			c.appCache = &localFlushCache{Cache: c.appCache, lc: c.localCache}
		}
	})
	return c.appCache
}

// HasCache reports whether a caching backend is configured, i.e. whether the
// client was created without [WithNoCache] (or DSORM_NO_CACHE).
func (c *Client) HasCache() bool {
	return c.client.Cacher() != nil
}

type options struct {
	projectID       string
	cache           ds.Cache
	datastoreClient *datastore.Client
	store           ds.Store
	encryptionKey   []byte
	noCache         bool
	queryCache      bool
	queryCacheTTL   time.Duration
	localCache      *LocalCacheConfig
	onErrorFn       OnErrorFunc
}

// OnErrorFunc handles internal non-fatal errors, i.e. errors that do not fail
// the operation that produced them.
type OnErrorFunc = ds.OnErrorFunc

// Option configures a [Client] created via [New].
type Option func(*options)

// WithProjectID sets the Google Cloud project ID. If not specified, the
// DATASTORE_PROJECT_ID or GOOGLE_CLOUD_PROJECT environment variables are
// used as fallbacks.
func WithProjectID(id string) Option {
	return func(o *options) {
		o.projectID = id
	}
}

// WithCache overrides the auto-detected caching backend with the provided
// implementation. By default, [New] selects Redis (via REDIS_URL env), App
// Engine Memcache, Redis (via REDIS_ADDR env), Cloudflare Durable Object, or
// in-memory cache, in that order.
func WithCache(c ds.Cache) Option {
	return func(o *options) {
		o.cache = c
	}
}

// WithDatastoreClient provides an existing cloud.google.com/go/datastore
// client instead of creating one internally. Useful for environments that
// require custom client configuration (e.g. emulator endpoints).
func WithDatastoreClient(c *datastore.Client) Option {
	return func(o *options) {
		o.datastoreClient = c
	}
}

// WithStore replaces the default Google Cloud Datastore backend with a
// custom [ds.Store] implementation (e.g. the local in-memory store for
// testing).
func WithStore(s ds.Store) Option {
	return func(o *options) {
		o.store = s
	}
}

// WithEncryptionKey sets the AES encryption key used for fields tagged
// with model:"<name>,encrypt". If not set, the DATASTORE_ENCRYPTION_KEY
// environment variable is used as a fallback at load/save time.
func WithEncryptionKey(key []byte) Option {
	return func(o *options) {
		o.encryptionKey = key
	}
}

// WithNoCache disables the caching layer entirely. All reads and writes
// go directly to the datastore with no intermediate cache. This is useful
// for distributed systems where no shared caching backend (Redis, Memcache)
// is available and the default in-memory cache would cause stale reads
// across instances.
//
// The same effect can be achieved by setting the DSORM_NO_CACHE environment
// variable to "1" or "true".
func WithNoCache() Option {
	return func(o *options) {
		o.noCache = true
	}
}

// WithQueryCache enables query caching. If a TTL is provided, it sets the expiration time.
// If no TTL is provided, it defaults to 1 hour.
func WithQueryCache(ttl ...time.Duration) Option {
	return func(o *options) {
		o.queryCache = true
		if len(ttl) > 0 {
			o.queryCacheTTL = ttl[0]
		} else {
			o.queryCacheTTL = time.Hour
		}
	}
}

// WithOnErrorFunc sets a handler for internal non-fatal errors, such as a
// failed query cache invalidation or a failed entity cache write. The
// operation that produced the error still succeeds; the error is reported so
// it can be logged or traced. When unset, such errors go to log.Println.
//
// Query cache invalidation failures arrive as [*InvalidateError], which carries
// the namespace and kinds that still need invalidating, so the handler can
// retry them via [Client.InvalidateKindsNS] instead of parsing the message.
func WithOnErrorFunc(f OnErrorFunc) Option {
	return func(o *options) {
		o.onErrorFn = f
	}
}

type contextKey string

var encryptionKeyKey contextKey = "dsorm_encryption_key"

// WithEncryptionKeyContext returns a copy of ctx carrying the given AES
// encryption key. This key takes priority over both [WithEncryptionKey]
// and the DATASTORE_ENCRYPTION_KEY environment variable when loading or
// saving fields tagged with model:"<name>,encrypt".
//
// Use this when the encryption key must be determined at runtime on a
// per-request basis (e.g. derived from user credentials or a key-management
// service) rather than fixed at [Client] creation time.
func WithEncryptionKeyContext(ctx context.Context, key []byte) context.Context {
	return context.WithValue(ctx, encryptionKeyKey, key)
}

// WithTenantContext returns a copy of ctx carrying the given cache tenant
// identifier. Multi-tenant cache backends (currently the Cloudflare Durable
// Object backend) isolate all cache operations performed with this context
// into that tenant's namespace; other backends ignore it.
//
// Use this to derive the tenant per-request (e.g. from the authenticated
// account) rather than fixing it at [Client] creation. When unset, the backend
// falls back to its configured default tenant.
func WithTenantContext(ctx context.Context, tenant string) context.Context {
	return ds.WithTenant(ctx, tenant)
}

// New creates a new [Client] with the given options.
//
// Caching backend is auto-detected in the following order unless overridden
// with [WithCache]:
//  1. Redis (when REDIS_URL environment variable is set, e.g. redis://host:6379/0)
//  2. App Engine Memcache (when running on App Engine)
//  3. Redis (when REDIS_ADDR environment variable is set)
//  4. Cloudflare Durable Object (when DSORM_CF_CACHE_URL environment variable is set)
//  5. In-memory cache (fallback)
func New(ctx context.Context, opts ...Option) (*Client, error) {
	o := &options{}
	for _, opt := range opts {
		opt(o)
	}

	var dsClient *datastore.Client
	var err error

	if o.store == nil {
		if o.datastoreClient != nil {
			dsClient = o.datastoreClient
		} else {
			if o.projectID == "" {
				o.projectID = os.Getenv("DATASTORE_PROJECT_ID")
			}
			if o.projectID == "" {
				o.projectID = os.Getenv("GOOGLE_CLOUD_PROJECT")
			}

			dsClient, err = datastore.NewClient(ctx, o.projectID)
			if err != nil {
				return nil, err
			}
		}
	}

	if !o.noCache {
		if noCacheEnv := os.Getenv("DSORM_NO_CACHE"); noCacheEnv == "1" || noCacheEnv == "true" {
			o.noCache = true
		}
	}

	if !o.noCache && o.cache == nil {
		if redisURL := os.Getenv("REDIS_URL"); redisURL != "" {
			o.cache, err = redis.NewCacheFromURL(redisURL)
			if err != nil {
				return nil, err
			}
		} else if appengine.IsAppEngine() || appengine.IsDevAppServer() {
			o.cache = memcache.NewCache()
		} else if redisAddr := os.Getenv("REDIS_ADDR"); redisAddr != "" {
			o.cache, err = redis.NewCache(redisAddr)
			if err != nil {
				return nil, err
			}
		} else if cfURL := os.Getenv("DSORM_CF_CACHE_URL"); cfURL != "" {
			o.cache, err = cloudflare.NewCache(cfURL)
			if err != nil {
				return nil, err
			}
		} else {
			o.cache = memory.NewCache()
		}
	}

	if o.encryptionKey != nil {
		ctx = context.WithValue(ctx, encryptionKeyKey, o.encryptionKey)
	}

	var dsOpts []ds.ClientOption
	if o.store != nil {
		dsOpts = append(dsOpts, ds.WithStore(o.store))
	} else {
		dsOpts = append(dsOpts, ds.WithDatastoreClient(dsClient))
	}
	dsOpts = append(dsOpts, ds.WithCachePrefix(o.projectID+":"))
	if o.onErrorFn != nil {
		dsOpts = append(dsOpts, ds.WithOnErrorFunc(o.onErrorFn))
	}

	dsoClient, err := ds.NewClient(ctx, o.cache, dsOpts...)
	if err != nil {
		return nil, err
	}

	c := &Client{
		client:        dsoClient,
		encKey:        o.encryptionKey,
		queryCache:    o.queryCache,
		queryCacheTTL: o.queryCacheTTL,
		onErrorFn:     o.onErrorFn,
	}

	// The query cache stores its generation counters and cached key sets in the
	// caching backend, so it cannot run without one. Disabling caching wins over
	// enabling the query cache — DSORM_NO_CACHE must stay safe to set on a
	// deployment whose code calls WithQueryCache.
	if c.queryCache && !c.HasCache() {
		c.queryCache = false
		c.onError(ctx, errors.New("dsorm: query cache disabled — no caching backend (WithNoCache or DSORM_NO_CACHE is set)"))
	}

	// The local query cache keys its entries by the query cache's generation
	// counters, so it cannot invalidate anything without them.
	if o.localCache != nil {
		if !c.queryCache {
			c.onError(ctx, errors.New("dsorm: local query cache disabled — it requires WithQueryCache"))
		} else if lc, err := newLocalCache(*o.localCache, o.queryCacheTTL); err != nil {
			c.onError(ctx, fmt.Errorf("dsorm: local query cache disabled: %w", err))
		} else {
			c.localCache = lc
		}
	}

	return c, nil
}

func (c *Client) context(ctx context.Context) context.Context {
	if c.encKey != nil && ctx.Value(encryptionKeyKey) == nil {
		return context.WithValue(ctx, encryptionKeyKey, c.encKey)
	}
	return ctx
}

// Keys returns a slice of datastore keys derived from a slice of model
// structs. Each entity's key is built from its model:"id", model:"parent",
// and model:"ns" struct tags.
func (c *Client) Keys(val interface{}) []*datastore.Key {
	t := reflect.TypeOf(val)
	var keys []*datastore.Key
	if t.Kind() == reflect.Slice {
		v := reflect.ValueOf(val)
		for i := 0; i < v.Len(); i++ {
			keys = append(keys, c.Key(v.Index(i).Interface()))
		}
	}
	return keys
}

// Key returns the datastore key for a single model struct. The key is
// constructed from the struct's model:"id" (string or int64), model:"parent"
// (datastore.Key or parent model pointer), and model:"ns" (namespace) tags.
func (c *Client) Key(val interface{}) *datastore.Key {
	t := reflect.TypeOf(val)
	v := reflect.ValueOf(val)
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
		v = v.Elem()
	}
	key := &datastore.Key{Kind: t.Name()}
	for _, field := range structtag.GetFieldsByTag(val, "model") {
		tag := field.Tag
		vv := v.Field(field.Index)
		switch tag {
		case "id":
			switch vv.Kind() {
			case reflect.String:
				key.Name = vv.String()
			case reflect.Int64:
				key.ID = vv.Int()
			}
		case "parent":
			vv := v.Field(field.Index)
			if p, ok := vv.Interface().(*datastore.Key); ok {
				key.Parent = p
				if p != nil && p.Namespace != "" {
					key.Namespace = p.Namespace
				}
			} else if vv.Kind() == reflect.Ptr && !vv.IsNil() && vv.Elem().Kind() == reflect.Struct {
				p := c.Key(vv.Interface())
				key.Parent = p
				if p != nil && p.Namespace != "" {
					key.Namespace = p.Namespace
				}
			}
		case "ns":
			switch vv.Kind() {
			case reflect.String:
				key.Namespace = vv.String()
			case reflect.Int64:
				v := vv.Int()
				if v > 0 {
					key.Namespace = strconv.FormatInt(v, 10)
				}
			}
		}
	}
	return key
}

// Get loads a single entity from the datastore into val. The entity's key
// is derived from val's struct tags (see [Client.Key]). After loading, the
// entity's [Base.LoadKey] is called to map the key back into the struct
// fields.
func (c *Client) Get(ctx context.Context, val interface{}) error {
	ctx = c.context(ctx)
	if err := initModel(ctx, val); err != nil {
		return err
	}
	key := c.Key(val)
	if err := c.client.Get(ctx, key, val); err != nil {
		return err
	}
	if v, ok := val.(datastore.KeyLoader); ok {
		if err := v.LoadKey(key); err != nil {
			return err
		}
	}
	return nil
}

// GetMulti loads multiple entities from the datastore. vals must be a
// slice of pointer-to-struct (e.g. []*MyModel). Entities that do not
// exist in the datastore are set to nil in the slice rather than
// returning an error. Only non-ErrNoSuchEntity errors are returned.
func (c *Client) GetMulti(ctx context.Context, vals interface{}) error {
	ctx = c.context(ctx)
	v := reflect.ValueOf(vals)
	if v.Kind() != reflect.Slice {
		return fmt.Errorf("datastore.DB.GetMulti: must be slice type not '%v'", v.Kind())
	}
	keys := c.Keys(vals)
	for i, k := range keys {
		if k != nil {
			vv := v.Index(i)
			vv.Set(reflect.New(v.Index(i).Type().Elem()))
			e := vv.Interface()
			if err := initModel(ctx, e); err != nil {
				return err
			}
		}
	}
	err := c.client.GetMulti(ctx, keys, vals)
	if err != nil {
		if mErr, ok := err.(datastore.MultiError); ok {
			for i, e := range mErr {
				if e == datastore.ErrNoSuchEntity {
					v.Index(i).Set(reflect.Zero(v.Index(i).Type()))
				} else if e != nil {
					return err
				}
			}
		} else {
			return err
		}
	}
	if err := loadKeys(v, keys); err != nil {
		return err
	}
	return nil
}

// Put saves a single entity to the datastore. For new entities with an
// auto-generated int64 ID, the ID is written back into the struct after
// a successful save. If val implements [BeforeSave], it is called before
// writing. If val implements [AfterSave], it is called after writing with
// the previous state of the entity.
func (c *Client) Put(ctx context.Context, val interface{}) error {
	ctx = c.context(ctx)
	if err := initModel(ctx, val); err != nil {
		return err
	}
	k := c.Key(val)
	k, err := c.client.Put(ctx, k, val)
	if err != nil {
		return err
	}
	if v, ok := val.(datastore.KeyLoader); ok {
		if err := v.LoadKey(k); err != nil {
			return err
		}
	}
	if as, ok := val.(AfterSave); ok {
		// Reconstruct old model using helper
		old, err := reconstructOldModel(ctx, val, k)
		if err != nil {
			return err
		}
		if err := as.AfterSave(ctx, old); err != nil {
			return err
		}
	}
	if err := markPersisted(ctx, val); err != nil {
		return err
	}
	if err := invalidateKinds(ctx, c, []kindNS{{ns: k.Namespace, kind: k.Kind}}); err != nil {
		c.onError(ctx, err)
	}
	return nil
}

// PutMulti saves multiple entities to the datastore. vals must be a slice
// of pointer-to-struct. Auto-generated IDs are written back into each
// struct. [BeforeSave] and [AfterSave] hooks are called for each entity
// that implements them. AfterSave hooks run concurrently.
func (c *Client) PutMulti(ctx context.Context, vals interface{}) error {
	ctx = c.context(ctx)
	v := reflect.ValueOf(vals)
	if v.Kind() != reflect.Slice {
		return fmt.Errorf("datastore.DB.PutMulti: must be slice type not '%v'", v.Kind())
	}
	var as []func() error
	for i := 0; i < v.Len(); i++ {
		e := v.Index(i).Interface()
		if err := initModel(ctx, e); err != nil {
			return err
		}

		if a, ok := e.(AfterSave); ok {
			// capture closure for AfterSave execution later
			// c.Key(e) gives us current state key
			k := c.Key(e)
			old, err := reconstructOldModel(ctx, e, k)
			if err != nil {
				return err
			}

			as = append(as, func() error {
				return a.AfterSave(ctx, old)
			})
		}
	}
	keys := c.Keys(vals)
	keys, err := c.client.PutMulti(ctx, keys, vals)
	if err != nil {
		return err
	}
	if err := loadKeys(v, keys); err != nil {
		return err
	}

	if len(as) > 0 {
		if err := util.Task(20, as, func(f func() error) error {
			return f()
		}); err != nil {
			return err
		}
	}

	for i := 0; i < v.Len(); i++ {
		if err := markPersisted(ctx, v.Index(i).Interface()); err != nil {
			return err
		}
	}

	if err := invalidateKinds(ctx, c, getKindsFromKeys(keys)); err != nil {
		c.onError(ctx, err)
	}
	return nil
}

// Delete removes a single entity from the datastore. If val implements
// [BeforeDelete], it is called before deletion. If val implements
// [AfterDelete], it is called after successful deletion.
func (c *Client) Delete(ctx context.Context, val interface{}) error {
	ctx = c.context(ctx)
	if bd, ok := val.(BeforeDelete); ok {
		if err := bd.BeforeDelete(ctx); err != nil {
			return err
		}
	}
	k := c.Key(val)
	err := c.client.Delete(ctx, k)
	if err != nil {
		return err
	}
	if ad, ok := val.(AfterDelete); ok {
		if err := ad.AfterDelete(ctx); err != nil {
			return err
		}
	}
	if err := invalidateKinds(ctx, c, []kindNS{{ns: k.Namespace, kind: k.Kind}}); err != nil {
		c.onError(ctx, err)
	}
	return nil
}

// DeleteMulti removes multiple entities from the datastore. vals can be
// a slice of model structs or a []*datastore.Key. [BeforeDelete] and
// [AfterDelete] hooks are called for each entity that implements them.
func (c *Client) DeleteMulti(ctx context.Context, vals interface{}) error {
	ctx = c.context(ctx)
	v := reflect.ValueOf(vals)
	if v.Kind() != reflect.Slice {
		return fmt.Errorf("datastore.c.DeleteMulti: must be slice type not '%v'", v.Kind())
	}

	// BeforeDelete Hooks
	var bds []func() error
	for i := 0; i < v.Len(); i++ {
		e := v.Index(i).Interface()
		if bd, ok := e.(BeforeDelete); ok {
			bds = append(bds, func() error {
				return bd.BeforeDelete(ctx)
			})
		}
	}
	if len(bds) > 0 {
		if err := util.Task(20, bds, func(f func() error) error {
			return f()
		}); err != nil {
			return err
		}
	}

	var keys []*datastore.Key
	if vKeys, ok := vals.([]*datastore.Key); ok {
		keys = vKeys
	} else {
		keys = c.Keys(vals)
	}
	if err := c.client.DeleteMulti(ctx, keys); err != nil {
		return err
	}

	// AfterDelete Hooks
	var ads []func() error
	for i := 0; i < v.Len(); i++ {
		e := v.Index(i).Interface()
		if ad, ok := e.(AfterDelete); ok {
			ads = append(ads, func() error {
				return ad.AfterDelete(ctx)
			})
		}
	}
	if len(ads) > 0 {
		if err := util.Task(20, ads, func(f func() error) error {
			return f()
		}); err != nil {
			return err
		}
	}
	if err := invalidateKinds(ctx, c, getKindsFromKeys(keys)); err != nil {
		c.onError(ctx, err)
	}
	return nil
}

type queryCacheData struct {
	Keys []*datastore.Key `json:"keys"`
	Next string           `json:"next"`
}

// Query executes a query using a keys-only strategy: it first fetches all
// matching keys, then hydrates the entities via [Client.GetMulti]. If vals
// is non-nil, it must be a pointer to a slice (e.g. *[]*MyModel) and will
// be populated with the loaded entities. The returned string is the cursor
// for pagination; pass it back as the cursor argument to resume.
//
// q is not modified, so a single builder can be shared across requests and
// goroutines. With [WithLocalQueryCache] the result may be served from an
// in-process cache, in which case the entities are rebuilt for this call.
func (c *Client) Query(ctx context.Context, q *QueryBuilder, cursor string, vals interface{}) ([]*datastore.Key, string, error) {
	ctx = c.context(ctx)
	var v reflect.Value
	if vals != nil {
		v = reflect.ValueOf(vals)
		if v.Kind() != reflect.Ptr {
			return nil, "", fmt.Errorf("datastore.DB.Query: must be pointer type not '%v'", v.Kind())
		}
		if v.Elem().Kind() != reflect.Slice {
			return nil, "", fmt.Errorf("datastore.DB.Query: must be slice type not '%v'", v.Elem().Kind())
		}
	}

	q = q.clone()
	if cursor != "" {
		q = q.Start(cursor)
	}
	q = q.KeysOnly()

	var (
		cacheKey string
		l1Key    string
		lc       *localCache
	)
	if c.queryCache {
		hash := q.Hash()
		// Generations are tracked per namespace so a write in one namespace
		// only invalidates that namespace's cached queries.
		ns := q.effectiveNamespace()
		version, restored := c.kindVersion(ctx, ns, q.Kind())
		cacheKey = fmt.Sprintf("qcache:%s:%s:v%d:%s", ns, q.Kind(), version, hash)

		if c.localCache.enabled(q.Kind()) && (vals == nil || v.Elem().Type().Elem().Kind() == reflect.Ptr) {
			lc = c.localCache
			if restored {
				// The shared generation counter was lost and this client
				// re-pinned its last known value; local entries built under it
				// outlived the data they were built from.
				lc.dropKind(ns, q.Kind())
			}
			l1Key = lc.entryKey(ns, q.Kind(), version, lc.generation(ns, q.Kind()), hash)
			if e := lc.get(ctx, l1Key, q.Kind()); e != nil && (vals == nil || e.props != nil) {
				if vals != nil {
					if err := c.rehydrate(ctx, v, e); err != nil {
						return nil, "", err
					}
				}
				return e.keys, q.endCursor(len(e.keys), e.next), nil
			}
		}
	}

	// Collapse concurrent identical misses, so a cold burst costs one query
	// rather than one per request.
	if lc != nil && vals != nil {
		e, shared, err := lc.flight.Do(l1Key, func() (*localEntry, error) {
			keys, next, err := c.queryRun(ctx, q, cacheKey, v, true)
			if err != nil {
				return nil, err
			}
			entry, err := lc.newEntry(l1Key, q.Kind(), keys, next, v.Elem())
			if err != nil {
				// Serve the result; just don't cache it.
				c.onError(ctx, err)
				return &localEntry{keys: keys, next: next, kind: q.Kind()}, nil
			}
			lc.add(l1Key, entry)
			return entry, nil
		})
		switch {
		case err != nil && !shared:
			return nil, "", err
		case err != nil:
			// The call we waited on failed, possibly only because its own
			// request was cancelled. Don't fail this request for another
			// request's reason; run the query here instead.
		case e == nil, shared && e.props == nil:
			// Nothing we can build entities from; run the query here.
		case shared:
			if err := c.rehydrate(ctx, v, e); err != nil {
				return nil, "", err
			}
			return e.keys, q.endCursor(len(e.keys), e.next), nil
		default:
			// We did the work; v is already populated.
			return e.keys, q.endCursor(len(e.keys), e.next), nil
		}
	}

	keys, next, err := c.queryRun(ctx, q, cacheKey, v, vals != nil)
	if err != nil {
		return nil, "", err
	}
	return keys, q.endCursor(len(keys), next), nil
}

// queryRun executes a query that the local cache could not answer: it consults
// the shared query cache, falls back to the datastore, and hydrates vals when
// asked. v is the pointer-to-slice given to [Client.Query] and is only touched
// when hydrate is set.
func (c *Client) queryRun(ctx context.Context, q *QueryBuilder, cacheKey string, v reflect.Value, hydrate bool) ([]*datastore.Key, string, error) {
	if cacheKey != "" {
		if cached, err := cache.Load[queryCacheData](ctx, c.Cache(), cacheKey); err == nil {
			if hydrate {
				if err := c.hydrateKeys(ctx, v, cached.Keys); err != nil {
					return nil, "", err
				}
			}
			return cached.Keys, cached.Next, nil
		}
	}

	var keys []*datastore.Key
	it := c.client.Run(ctx, q)
	for {
		k, err := it.Next(nil)
		if err == iterator.Done {
			break
		} else if err != nil {
			return nil, "", err
		}
		keys = append(keys, k)
	}
	next, err := it.Cursor()
	if err != nil {
		return nil, "", err
	}

	if cacheKey != "" {
		if err := cache.Save(ctx, c.Cache(), cacheKey, queryCacheData{
			Keys: keys,
			Next: next,
		}, c.queryCacheTTL); err != nil {
			c.onError(ctx, fmt.Errorf("dsorm: save query cache %q: %w", cacheKey, err))
		}
	}

	if hydrate {
		if err := c.hydrateKeys(ctx, v, keys); err != nil {
			return nil, "", err
		}
	}
	return keys, next, nil
}

// hydrateKeys sizes the destination slice to keys and loads the entities.
func (c *Client) hydrateKeys(ctx context.Context, v reflect.Value, keys []*datastore.Key) error {
	v.Elem().Set(reflect.MakeSlice(v.Elem().Type(), len(keys), len(keys)))
	if len(keys) == 0 {
		return nil
	}
	vSlice := v.Elem()
	for i := 0; i < vSlice.Len(); i++ {
		if vSlice.Index(i).Kind() == reflect.Ptr && vSlice.Index(i).IsNil() {
			newElem := reflect.New(vSlice.Index(i).Type().Elem())
			vSlice.Index(i).Set(newElem)
			if err := initModel(ctx, newElem.Interface()); err != nil {
				return err
			}
		}
	}
	if err := loadKeys(vSlice, keys); err != nil {
		return err
	}
	return c.GetMulti(ctx, vSlice.Interface())
}

// rehydrate builds fresh entities from a local cache entry. It mirrors the
// load path — initModel, loadModel, OnLoad, LoadKey — so a rehydrated entity
// is indistinguishable from a freshly loaded one: it carries this request's
// context, the property list it was built from as its change-tracking
// baseline, and its key, and is therefore safe to mutate and Put. Each call
// decodes its own copy; entities are never shared between callers.
func (c *Client) rehydrate(ctx context.Context, v reflect.Value, e *localEntry) error {
	slice := v.Elem()
	slice.Set(reflect.MakeSlice(slice.Type(), len(e.keys), len(e.keys)))
	elemType := slice.Type().Elem()
	if elemType.Kind() != reflect.Ptr {
		return fmt.Errorf("dsorm: local query cache: must be slice of pointer not '%v'", elemType.Kind())
	}
	for i, k := range e.keys {
		if i >= len(e.props) || e.props[i] == nil {
			// The entity did not exist when the query ran; leave the nil that
			// GetMulti would have left.
			continue
		}
		var pl datastore.PropertyList
		if err := ds.UnmarshalPropertyList(e.props[i], &pl); err != nil {
			return fmt.Errorf("dsorm: local query cache decode %q: %w", e.kind, err)
		}
		elem := reflect.New(elemType.Elem())
		val := elem.Interface()
		if err := initModel(ctx, val); err != nil {
			return err
		}
		if err := loadModel(ctx, val, pl); err != nil {
			return err
		}
		if ol, ok := val.(OnLoad); ok {
			if err := ol.OnLoad(ctx); err != nil {
				return err
			}
		}
		if kl, ok := val.(datastore.KeyLoader); ok {
			if err := kl.LoadKey(k); err != nil {
				return err
			}
		}
		slice.Index(i).Set(elem)
	}
	return nil
}

// Transaction wraps a datastore transaction with dsorm functionality
// including automatic key mapping, lifecycle hooks, and pending key
// resolution for auto-ID entities.
type Transaction struct {
	tx      *ds.Transaction
	client  *Client
	ctx     context.Context
	pending []pendingItem
	modKeys []*datastore.Key
}

type pendingItem struct {
	pk   *datastore.PendingKey
	item interface{}
}

// Get loads a single entity within the transaction. Behaves like
// [Client.Get] but operates within the transaction's isolation.
func (t *Transaction) Get(val interface{}) error {
	if err := initModel(t.ctx, val); err != nil {
		return err
	}
	key := t.client.Key(val)
	if err := t.tx.Get(key, val); err != nil {
		return err
	}
	if v, ok := val.(datastore.KeyLoader); ok {
		if err := v.LoadKey(key); err != nil {
			return err
		}
	}
	return nil
}

// GetMulti loads multiple entities within the transaction. Behaves like
// [Client.GetMulti]: entities that do not exist are set to nil in the
// slice.
func (t *Transaction) GetMulti(vals interface{}) error {
	v := reflect.ValueOf(vals)
	if v.Kind() != reflect.Slice {
		return fmt.Errorf("dsorm.Transaction.GetMulti: must be slice type not '%v'", v.Kind())
	}
	keys := t.client.Keys(vals)
	for i, k := range keys {
		if k != nil {
			vv := v.Index(i)
			vv.Set(reflect.New(v.Index(i).Type().Elem()))
			e := vv.Interface()
			if err := initModel(t.ctx, e); err != nil {
				return err
			}
		}
	}
	err := t.tx.GetMulti(keys, vals)
	if err != nil {
		if mErr, ok := err.(datastore.MultiError); ok {
			for i, e := range mErr {
				if e == datastore.ErrNoSuchEntity {
					v.Index(i).Set(reflect.Zero(v.Index(i).Type()))
				} else if e != nil {
					return err
				}
			}
		} else {
			return err
		}
	}
	if err := loadKeys(v, keys); err != nil {
		return err
	}
	return nil
}

// Put saves a single entity within the transaction. For new entities with
// auto-generated IDs, the ID is resolved after [Client.Transact] commits
// successfully.
func (t *Transaction) Put(val interface{}) error {
	if err := initModel(t.ctx, val); err != nil {
		return err
	}
	k := t.client.Key(val)
	pk, err := t.tx.Put(k, val)
	if err != nil {
		return err
	}
	if pk != nil {
		t.pending = append(t.pending, pendingItem{pk, val})
	}
	t.modKeys = append(t.modKeys, k)
	if v, ok := val.(datastore.KeyLoader); ok {
		if err := v.LoadKey(k); err != nil {
			return err
		}
	}
	if as, ok := val.(AfterSave); ok {
		old, err := reconstructOldModel(t.ctx, val, k)
		if err != nil {
			return err
		}
		if err := as.AfterSave(t.ctx, old); err != nil {
			return err
		}
	}
	return markPersisted(t.ctx, val)
}

// PutMulti saves multiple entities within the transaction. Auto-generated
// IDs are resolved after [Client.Transact] commits.
func (t *Transaction) PutMulti(vals interface{}) error {
	v := reflect.ValueOf(vals)
	if v.Kind() != reflect.Slice {
		return fmt.Errorf("dsorm.Transaction.PutMulti: must be slice type not '%v'", v.Kind())
	}
	var as []func() error
	for i := 0; i < v.Len(); i++ {
		e := v.Index(i).Interface()
		if err := initModel(t.ctx, e); err != nil {
			return err
		}

		if a, ok := e.(AfterSave); ok {
			k := t.client.Key(e)
			old, err := reconstructOldModel(t.ctx, e, k)
			if err != nil {
				return err
			}

			as = append(as, func() error {
				return a.AfterSave(t.ctx, old)
			})
		}
	}
	keys := t.client.Keys(vals)
	pks, err := t.tx.PutMulti(keys, vals)
	if err != nil {
		return err
	}
	if len(pks) == v.Len() {
		for i, pk := range pks {
			if pk != nil {
				t.pending = append(t.pending, pendingItem{pk, v.Index(i).Interface()})
			}
		}
	}
	t.modKeys = append(t.modKeys, keys...)
	if err := loadKeys(v, keys); err != nil {
		return err
	}

	if len(as) > 0 {
		if err := util.Task(20, as, func(f func() error) error {
			return f()
		}); err != nil {
			return err
		}
	}

	for i := 0; i < v.Len(); i++ {
		if err := markPersisted(t.ctx, v.Index(i).Interface()); err != nil {
			return err
		}
	}
	return nil
}

// Delete removes a single entity within the transaction.
func (t *Transaction) Delete(val interface{}) error {
	if bd, ok := val.(BeforeDelete); ok {
		if err := bd.BeforeDelete(t.ctx); err != nil {
			return err
		}
	}
	k := t.client.Key(val)
	if err := t.tx.Delete(k); err != nil {
		return err
	}
	t.modKeys = append(t.modKeys, k)
	if ad, ok := val.(AfterDelete); ok {
		return ad.AfterDelete(t.ctx)
	}
	return nil
}

// DeleteMulti removes multiple entities within the transaction.
func (t *Transaction) DeleteMulti(vals interface{}) error {
	v := reflect.ValueOf(vals)
	if v.Kind() != reflect.Slice {
		return fmt.Errorf("dsorm.Transaction.DeleteMulti: must be slice type not '%v'", v.Kind())
	}

	// BeforeDelete Hooks
	var bds []func() error
	for i := 0; i < v.Len(); i++ {
		e := v.Index(i).Interface()
		if bd, ok := e.(BeforeDelete); ok {
			bds = append(bds, func() error {
				return bd.BeforeDelete(t.ctx)
			})
		}
	}
	if len(bds) > 0 {
		if err := util.Task(20, bds, func(f func() error) error {
			return f()
		}); err != nil {
			return err
		}
	}

	var keys []*datastore.Key
	if vKeys, ok := vals.([]*datastore.Key); ok {
		keys = vKeys
	} else {
		keys = t.client.Keys(vals)
	}
	if err := t.tx.DeleteMulti(keys); err != nil {
		return err
	}
	t.modKeys = append(t.modKeys, keys...)
	// AfterDelete Hooks
	var ads []func() error
	for i := 0; i < v.Len(); i++ {
		e := v.Index(i).Interface()
		if ad, ok := e.(AfterDelete); ok {
			ads = append(ads, func() error {
				return ad.AfterDelete(t.ctx)
			})
		}
	}
	if len(ads) > 0 {
		if err := util.Task(20, ads, func(f func() error) error {
			return f()
		}); err != nil {
			return err
		}
	}
	return nil
}

// Transact runs f inside a datastore transaction. If f returns nil, the
// transaction is committed and any pending auto-generated IDs are resolved
// back into their corresponding structs via [Base.LoadKey]. If f returns
// an error, the transaction is rolled back.
func (c *Client) Transact(ctx context.Context, f func(tx *Transaction) error) (*datastore.Commit, error) {
	var pending []pendingItem
	var modKeys []*datastore.Key

	cmt, err := c.client.RunInTransaction(ctx, func(tx *ds.Transaction) error {
		dsormTx := &Transaction{
			tx:     tx,
			client: c,
			ctx:    ctx,
		}
		if err := f(dsormTx); err != nil {
			return err
		}
		pending = dsormTx.pending
		modKeys = dsormTx.modKeys
		return nil
	})
	if err != nil {
		return nil, err
	}

	if len(pending) > 0 && cmt != nil {
		// Resolve pending keys
		for _, p := range pending {
			k := cmt.Key(p.pk)
			if k != nil {
				if v, ok := p.item.(datastore.KeyLoader); ok {
					if err := v.LoadKey(k); err != nil {
						// Should we error here? The TX is already committed.
						// Logging or returning error is tricky.
						return cmt, err
					}
				}
			}
		}
	}
	if cmt != nil {
		if err := invalidateKinds(ctx, c, getKindsFromKeys(modKeys)); err != nil {
			c.onError(ctx, err)
		}
	}
	return cmt, nil

}

// Close closes the underlying datastore and cache connections.
func (c *Client) Close() error {
	return c.client.Close()
}

// Store returns the underlying [ds.Store]. To access backend-specific
// clients, type-assert to [ds.CloudAccess] or [ds.LocalAccess]:
//
//	if ca, ok := c.Store().(ds.CloudAccess); ok {
//	    raw := ca.DatastoreClient()
//	}
//	if la, ok := c.Store().(ds.LocalAccess); ok {
//	    sqlDB, err := la.DB("")
//	}
func (c *Client) Store() ds.Store {
	return c.client.Store
}

func loadKeys(v reflect.Value, keys []*datastore.Key) error {
	for i, k := range keys {
		if k != nil {
			vv := v.Index(i)
			if vv.IsNil() {
				continue
			}
			if v, ok := vv.Interface().(datastore.KeyLoader); ok {
				if err := v.LoadKey(k); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// Query is a generic convenience wrapper around [Client.Query] that returns
// a typed slice. It handles allocation and type assertion internally.
func Query[T Model](ctx context.Context, c *Client, q *QueryBuilder, cursor string) ([]T, string, error) {
	var dst []T
	_, next, err := c.Query(ctx, q, cursor, &dst)
	if err != nil {
		return nil, "", err
	}
	return dst, next, nil
}

// GetMulti is a generic convenience wrapper around [Client.GetMulti] that
// accepts a slice of IDs (int, int64, string, or *datastore.Key) or model
// structs and returns a typed slice. Entities that do not exist in the
// datastore are set to nil in the returned slice.
func GetMulti[T Model](ctx context.Context, c *Client, ids any) ([]T, error) {
	v := reflect.ValueOf(ids)
	if v.Kind() != reflect.Slice {
		return nil, fmt.Errorf("dsorm.GetMulti: ids must be a slice, got %v", v.Kind())
	}

	// 1. Determine Kind from T
	// T is usually *MyModel
	tType := reflect.TypeOf(new(T)).Elem()
	if tType.Kind() == reflect.Ptr {
		tType = tType.Elem()
	}
	kind := tType.Name()

	keys := make([]*datastore.Key, v.Len())
	for i := 0; i < v.Len(); i++ {
		item := v.Index(i)
		val := item.Interface()
		switch k := val.(type) {
		case *datastore.Key:
			keys[i] = k
		case string:
			keys[i] = datastore.NameKey(kind, k, nil)
		case int64:
			keys[i] = datastore.IDKey(kind, k, nil)
		case int:
			keys[i] = datastore.IDKey(kind, int64(k), nil)
		default:
			// check if it's a struct or ptr to struct, assume it's a Model we can derive key from
			if item.Kind() == reflect.Struct || (item.Kind() == reflect.Ptr && item.Elem().Kind() == reflect.Struct) {
				keys[i] = c.Key(val)
			} else {
				return nil, fmt.Errorf("dsorm.GetMulti: unsupported ID type at index %d: %T", i, val)
			}
		}
	}

	dst := make([]T, len(keys))
	dstVal := reflect.ValueOf(dst)
	for i := 0; i < dstVal.Len(); i++ {
		if dstVal.Index(i).Kind() == reflect.Ptr && dstVal.Index(i).IsNil() {
			newElem := reflect.New(dstVal.Index(i).Type().Elem())
			dstVal.Index(i).Set(newElem)
			if err := initModel(ctx, newElem.Interface()); err != nil {
				return nil, err
			}
		}
	}
	if err := loadKeys(dstVal, keys); err != nil {
		return nil, err
	}
	if err := c.GetMulti(ctx, dst); err != nil {
		return nil, err
	}
	return dst, nil
}

// ------------------------------------------------------------------
// Caching for Performance
// ------------------------------------------------------------------

var typeCache sync.Map

type typeInfo struct {
	idField       *structtag.StructField
	parentField   *structtag.StructField
	nsField       *structtag.StructField
	createdField  *structtag.StructField
	modifiedField *structtag.StructField

	marshalFields     map[string]*fieldInfo // for Load (lookup by prop name)
	marshalFieldsList []*fieldInfo          // for Save (ordered iteration)

	// excludeProps lists property names that should be auto-excluded from
	// datastore.SaveStruct output (model built-in fields + marshal/encrypt fields).
	excludeProps map[string]bool

	// propClasses caches classify results: property name → propClass.
	propClasses sync.Map
}

type fieldInfo struct {
	Index   int
	Name    string
	Encrypt bool
}

// propNameForField returns the datastore property name for a struct field.
// It checks the "datastore" tag first; if absent, uses the Go field name.
func propNameForField(field *structtag.StructField) string {
	if dsTag, ok := field.Value("datastore"); ok {
		parts := strings.Split(dsTag, ",")
		if parts[0] != "" && parts[0] != "-" {
			return parts[0]
		}
	}
	return field.FieldName
}

func getTypeInfo(t reflect.Type) *typeInfo {
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	if v, ok := typeCache.Load(t); ok {
		return v.(*typeInfo)
	}

	info := &typeInfo{
		marshalFields: make(map[string]*fieldInfo),
		excludeProps:  make(map[string]bool),
	}

	// Model tags — parse all options from model:"value,opt1,opt2"
	dummy := reflect.New(t).Interface()

	for _, field := range structtag.GetFieldsByTag(dummy, "model") {
		parts := strings.Split(field.Tag, ",")
		primary := parts[0]

		// Parse options
		hasStore := false
		hasMarshal := false
		hasEncrypt := false
		for _, opt := range parts[1:] {
			switch opt {
			case "store":
				hasStore = true
			case "marshal":
				hasMarshal = true
			case "encrypt":
				hasEncrypt = true
			}
		}

		switch primary {
		case "id":
			info.idField = field
			if !hasStore {
				info.excludeProps[propNameForField(field)] = true
			}
		case "parent":
			info.parentField = field
			if !hasStore {
				info.excludeProps[propNameForField(field)] = true
			}
		case "ns":
			info.nsField = field
			if !hasStore {
				info.excludeProps[propNameForField(field)] = true
			}
		case "created":
			info.createdField = field
		case "modified":
			info.modifiedField = field
		default:
			// model:"name,marshal" or model:"name,encrypt"
			if hasMarshal || hasEncrypt {
				fi := &fieldInfo{
					Index:   field.Index,
					Name:    primary,
					Encrypt: hasEncrypt,
				}
				info.marshalFields[primary] = fi
				info.marshalFieldsList = append(info.marshalFieldsList, fi)
				// Auto-exclude from datastore.SaveStruct output
				info.excludeProps[propNameForField(field)] = true
			}
		}
	}

	typeCache.Store(t, info)
	return info
}

// kindNS identifies a kind within a datastore namespace. Query cache
// generations are tracked per (namespace, kind) pair so that writing an entity
// in one namespace does not invalidate the cached queries of every other
// namespace.
type kindNS struct {
	ns   string
	kind string
}

// kindVersionKey returns the cache key holding the query cache generation
// counter for a kind within a namespace. Datastore namespace ids cannot
// contain ':', so the encoding is unambiguous.
func kindVersionKey(ns, kind string) string {
	return "kind_v:" + ns + ":" + kind
}

// InvalidateError reports that the query cache generation counter could not be
// bumped for one or more kinds within a single namespace. The write that
// triggered the invalidation still succeeded; the cached queries for these
// kinds are stale until a later invalidation lands or their TTL expires.
//
// It carries the namespace and kinds so a handler installed with
// [WithOnErrorFunc] can retry the exact invalidation that failed:
//
//	func onErr(ctx context.Context, err error) {
//	    var ie *dsorm.InvalidateError
//	    if errors.As(err, &ie) {
//	        // retry with backoff; args match InvalidateKindsNS
//	        client.InvalidateKindsNS(ctx, ie.NS, ie.Kinds...)
//	    }
//	}
//
// A single invalidation spanning several namespaces (e.g. a [Client.PutMulti]
// with keys in more than one) reports one InvalidateError per namespace, joined
// with [errors.Join]. Use [InvalidateErrors] to recover all of them; errors.As
// only yields the first.
type InvalidateError struct {
	// NS is the datastore namespace, "" for the default namespace.
	NS string
	// Kinds are the kinds whose generation counter could not be bumped,
	// sorted. Pass them straight to [Client.InvalidateKindsNS] to retry.
	Kinds []string
	// Err is the underlying cache backend error.
	Err error
}

func (e *InvalidateError) Error() string {
	return fmt.Sprintf("dsorm: invalidate query cache for kind(s) %s in namespace %q: %v",
		strings.Join(e.Kinds, ", "), e.NS, e.Err)
}

func (e *InvalidateError) Unwrap() error { return e.Err }

// InvalidateErrors returns every [InvalidateError] contained in err, walking
// wrapped and joined errors. It returns nil if there are none, so a handler can
// range over the result unconditionally.
func InvalidateErrors(err error) []*InvalidateError {
	var out []*InvalidateError
	var walk func(error)
	walk = func(e error) {
		for e != nil {
			if ie, ok := e.(*InvalidateError); ok {
				out = append(out, ie)
			}
			switch u := e.(type) {
			case interface{ Unwrap() error }:
				e = u.Unwrap()
			case interface{ Unwrap() []error }:
				for _, sub := range u.Unwrap() {
					walk(sub)
				}
				return
			default:
				return
			}
		}
	}
	walk(err)
	return out
}

// invalidateKinds increments the cache version for the given kinds within
// their namespaces, effectively invalidating any cached queries for them.
//
// Every kind is attempted independently: one failing kind does not abandon the
// rest, so the returned [InvalidateError] values name exactly the kinds that
// still need invalidating.
func invalidateKinds(ctx context.Context, c *Client, kinds []kindNS) error {
	if !c.queryCache || len(kinds) == 0 {
		return nil
	}

	var (
		mu     sync.Mutex
		failed = make(map[string][]string) // namespace -> failed kinds
		causes = make(map[string]error)    // namespace -> first underlying error
		wg     sync.WaitGroup
	)

	seen := make(map[kindNS]bool)
	for _, k := range kinds {
		if seen[k] {
			continue
		}
		seen[k] = true
		wg.Add(1)
		go func(k kindNS) {
			defer wg.Done()
			vKey := kindVersionKey(k.ns, k.kind)
			// The local generation counter advances on every write regardless
			// of whether the shared counter can be bumped, so this instance
			// always reads its own writes.
			if c.localCache.enabled(k.kind) {
				c.localCache.bumpGeneration(k.ns, k.kind)
			}
			newV, err := c.Cache().Increment(ctx, vKey, 1, 0)
			if err != nil {
				// The pinned version is no longer trustworthy; make the next
				// query re-read it rather than serve the pre-write generation.
				forgetVersion(ctx, vKey)
				mu.Lock()
				if _, ok := causes[k.ns]; !ok {
					causes[k.ns] = err
				}
				failed[k.ns] = append(failed[k.ns], k.kind)
				mu.Unlock()
				return
			}
			c.localVersions.Store(vKey, newV)
			noteVersion(ctx, vKey, newV)
		}(k)
	}
	wg.Wait()

	if len(failed) == 0 {
		return nil
	}
	nss := make([]string, 0, len(failed))
	for ns := range failed {
		nss = append(nss, ns)
	}
	slices.Sort(nss)
	errs := make([]error, 0, len(nss))
	for _, ns := range nss {
		ks := failed[ns]
		slices.Sort(ks)
		errs = append(errs, &InvalidateError{NS: ns, Kinds: ks, Err: causes[ns]})
	}
	if len(errs) == 1 {
		return errs[0]
	}
	return errors.Join(errs...)
}

// InvalidateKinds manually invalidates the query cache for the given kinds in
// the default (empty) namespace. This is useful if you bypass the dsorm.Client
// and interact directly with the underlying Store() to modify entities, as
// those operations won't automatically trigger query cache invalidation.
//
// Use [Client.InvalidateKindsNS] for entities stored in a namespace.
func (c *Client) InvalidateKinds(ctx context.Context, kinds ...string) error {
	return c.InvalidateKindsNS(ctx, "", kinds...)
}

// InvalidateKindsNS manually invalidates the query cache for the given kinds
// within a single datastore namespace. Generations are tracked per namespace,
// so cached queries of other namespaces are left intact.
func (c *Client) InvalidateKindsNS(ctx context.Context, ns string, kinds ...string) error {
	kns := make([]kindNS, 0, len(kinds))
	for _, k := range kinds {
		kns = append(kns, kindNS{ns: ns, kind: k})
	}
	return invalidateKinds(ctx, c, kns)
}

func getKindsFromKeys(keys []*datastore.Key) []kindNS {
	var kinds []kindNS
	seen := make(map[kindNS]bool)
	for _, k := range keys {
		if k == nil {
			continue
		}
		kn := kindNS{ns: k.Namespace, kind: k.Kind}
		if !seen[kn] {
			seen[kn] = true
			kinds = append(kinds, kn)
		}
	}
	return kinds
}
