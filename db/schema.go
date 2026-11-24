package db

import (
	"reflect"
	"unsafe"

	"github.com/ivanjoz/genix-orm/dataframe"
)

// Coln is the type-erased handle for a column, as referenced from a schema
// declaration or an index. Both Col and ColSlice satisfy it.
type Coln interface {
	GetInfo() ColumnInfo
	GetName() string
}

// Cols returns columns as the slice required by schema declarations.
func Cols(columns ...Coln) []Coln {
	return columns
}

// ColGetInfoPointer is implemented by every column handle so the schema
// compiler can stamp resolved metadata into it in place.
type ColGetInfoPointer interface {
	GetInfoPointer() *ColumnInfo
	SetSchemaStruct(any)
	SetTableInfo(*TableInfo)
}

type ColumnSetInfo interface {
	SetName(string)
	SetTableInfo(*TableInfo)
	SetSchemaStruct(any)
}

// Index kinds. The names describe intent, not a physical structure: a driver
// maps each onto whatever it actually has (a Scylla materialized view, a
// DynamoDB GSI) and rejects the ones it cannot express.
const (
	TypeGlobalIndex int8 = 1
	TypeLocalIndex  int8 = 2
	// TypeCacheGroupFromKey is a cache group (TypeCacheGroup) whose Keys are a prefix of the table's
	// KeyIntPacking: a group is a range of the packed primary key, so it needs no index of its own.
	TypeCacheGroupFromKey int8 = 4
	TypeView              int8 = 6
	TypeViewTable         int8 = 9
	// TypeDelta is a delta-cache index (Scylla: db/cache delta_window.go). Every Key is pinned: a
	// read covers one prefix per combination of key values, the last Key's from Delta()'s values, the
	// others from equalities, and a key with neither fans out over its FixedValues. The Scylla driver
	// compiles it to a materialized view holding every stored column, keyed by the partition, the
	// key values and updated ([keys…][updated]): Delta() reads whole records from it, and the query
	// planner serves plain reads on the keys with it. A record whose key value changes (a status
	// included) is recorded as removed from its old prefix. Records of a TypeDelta table are never
	// hard-deleted: a soft delete (Status 0) is a write like any other. A keyless TypeDelta syncs the
	// whole partition.
	TypeDelta int8 = 10
	// TypeCacheGroup buckets records by their Keys' values: QueryIndexGroup reads them grouped, and a
	// client holding a group at its LastWrite gets it back as metadata only. Every write marks the
	// groups it touches in <table>__index_updated. On Scylla one Key is a local index on the column;
	// several Keys are hashed into a virtual column with a local index, or a global one when a Key is
	// a slice (Scylla has no local index on a collection).
	TypeCacheGroup int8 = 11
	// TypeCacheGroupS3 is a TypeCacheGroup (same indexes, same marks) whose settled groups the server
	// also keeps in the file store, one file per group labelled with its last_write: a client that
	// lacks a group is answered from the file instead of a database read. The record type must
	// round-trip through colbin (no cb:"-" on a stored column). There is no FromKey variant: a FromKey
	// group is a primary-key range read, already cheap.
	TypeCacheGroupS3 int8 = 12
	// TypeCacheGroupNoIndex is a cache group that writes nothing: no index, no hash column, no marks.
	// It reads through its base group — the TypeCacheGroupFromKey group with the most Keys, all of
	// them among its own — as that group's primary-key range, filters its other Keys in memory, and
	// carries the base group's last_write. A write to a base group therefore refreshes every group
	// built on it (Scylla only).
	TypeCacheGroupNoIndex int8 = 13
	// TypeUniqueIndex is a native unique index on (partition, Keys…) on PostgreSQL and MariaDB: two
	// records of one partition can never share the Keys' values, so a natural key (a lot's date,
	// supplier and name) is enforced by the database instead of a lookup before the insert. Reads
	// with an equality on a prefix of the Keys route through it.
	//
	// Its records are created with Insert (or an autoincrement Upsert, which mints new keys): a
	// duplicate fails the write, and inside db.RunTransaction it reruns the body, which then finds the
	// winner's record. A write that may overwrite a stored row (an Update, an Upsert of given keys)
	// may not write the Keys: MariaDB's ON DUPLICATE KEY UPDATE would resolve a clash on the unique
	// index by updating the other row. Other drivers refuse it.
	TypeUniqueIndex int8 = 14
)

// IndexTypeNames labels index kinds for logs and deploy output.
var IndexTypeNames = map[int8]string{
	TypeGlobalIndex:       "Global Index",
	TypeLocalIndex:        "Local Index",
	3:                     "Hash Index",
	TypeCacheGroupFromKey: "Cache Group From Key",
	TypeView:              "View",
	TypeViewTable:         "View Table",
	TypeDelta:             "Delta",
	TypeCacheGroup:        "Cache Group",
	TypeCacheGroupS3:      "Cache Group S3",
	TypeCacheGroupNoIndex: "Cache Group No Index",
	TypeUniqueIndex:       "Unique Index",
}

// ColumnNameUpdated is the column the ORM maintains as every record's last-write timestamp. It is
// resolved by name rather than declared, so the query side and the drivers share one spelling.
const ColumnNameUpdated = "updated"

// ColumnNameCreated is the column the ORM maintains as every record's creation timestamp.
const ColumnNameCreated = "created"

// ColumnNameVersion is the column the ORM maintains as every record's write count on a table with a
// TypeDelta index: 1 on insert, one more on every write, 1 again after cache.MaxVersion. Dynamo's
// delta log carries it and the client skips a logged write whose version it already holds; Scylla's
// delta window hashes (ID, version), so two writes in one Updated tick still differ. The record
// declares it as `Version int16 json:"ver,omitempty"`.
const ColumnNameVersion = "version"

// MaxTableID is the largest value TableSchema.ID can hold.
const MaxTableID = int16(1<<14 - 1)

type Index struct {
	Type int8
	Keys []Coln
	// Cols declares the non-key payload columns to keep in the index.
	// When empty, the ORM keeps the previous SELECT * behavior.
	Cols []Coln
	// Partition overrides the partition column of the generated index.
	// When empty the index keeps the base table partition, which is what
	// almost every schema wants: key = (part_col) new_col, pk_col
	Partition Coln
	// Create a hash for use with IN operators
	UseHash bool
	// DeltaReplaceThreshold (TypeDelta) is how many changed or moved records a sync answers before
	// it answers a replace instead; 0 is cache.DefaultDeltaReplaceThreshold.
	DeltaReplaceThreshold int
}

// FixedValues pins down the set of values a column can hold. Declaring it lets the schema
// compiler size the column's bit slot inside a packed key (see TypeDelta) and lets Delta()
// enumerate every value of a sync-filter column, neither of which is derivable from the Go type.
type FixedValues struct {
	Col          Coln
	Values       []int64
	ValuesString []string // Not used, meaby in the future
	Min          int64
	Max          int64
}

// Bounds returns the inclusive range this declaration pins down, preferring an explicit Values
// list over Min/Max. The third result is false when neither was declared, leaving the column's
// width unknown to whatever wanted to size a packed slot from it.
func (f FixedValues) Bounds() (int64, int64, bool) {
	if len(f.Values) > 0 {
		minValue, maxValue := f.Values[0], f.Values[0]
		for _, value := range f.Values[1:] {
			if value < minValue {
				minValue = value
			}
			if value > maxValue {
				maxValue = value
			}
		}
		return minValue, maxValue, true
	}
	// A Max of zero cannot describe a useful range, so it reads as "not declared" rather than
	// as a column pinned to the single value 0.
	if f.Max > 0 {
		return f.Min, f.Max, true
	}
	return 0, 0, false
}

// TableSchema is the single, driver-independent declaration of a table. Each
// driver reads the subset it can honour and fails loudly at compile time on the
// rest, so a table never silently loses a key or an index under a driver that
// cannot express it.
type TableSchema struct {
	// ID is the table's stable, hand-assigned identity, unique across the whole project and never
	// derived from the name. It names the table's cache files (db/cache), so changing it silently
	// repoints them. Range: 1..MaxTableID.
	ID int16
	// Namespace is the logical grouping a table lives in — a keyspace on Scylla.
	Namespace string
	Name      string
	Keys      []Coln
	Partition Coln
	// TextSearch declares the table's text index, kept by the backend set with
	// SetTextSearchBackend. It requires a single numeric key that fits int32.
	TextSearch        *TextSearch
	Indexes           []Index
	SequenceColumn    Coln
	CounterColumn     Coln
	UseSequences      bool
	SequencePartCol   Coln
	KeyConcatenated   []Coln
	KeyIntPacking     []Coln
	AutoincrementPart Coln
	// DisableDefaultColumns prevents the ORM from adding its DB-only "created" and "updated"
	// timestamp columns. Explicitly declared columns with those names remain regular user columns.
	DisableDefaultColumns bool
	// CacheByIDs opts the table into the by-IDs cache (db/cache): writes raise the record's slot in
	// its partition's slot file, and QueryCachedIDs skips reading rows whose slot did not move. The
	// table needs one integer key and the record an `Updated int32 json:"upd"` field.
	CacheByIDs bool
	// ColumnStore keeps the table in rows and in columns (OceanBase's hybrid store: WITH COLUMN
	// GROUP(all columns, each column)), for a table read mostly by scans and aggregations. Drivers
	// without a column store ignore it.
	ColumnStore bool
	// Log declares an append-only telemetry table: rows written once, read by range, dropped by age.
	// Drivers without a storage suited to it ignore it.
	Log *LogStorage
	// GenericRecord maps this table's columns onto the flat shape returned by
	// QueryCachedGenericByIDs, so a single endpoint can resolve labels for any table by name.
	GenericRecord GenericRecordSchema
	// UseListAsDefault makes slice columns map to an ordered collection instead of a
	// set when no explicit ",list" / ",set" db tag is set. Per-field tags still
	// override this default.
	UseListAsDefault bool
	FixedValues      []FixedValues
	// DataFrames declares group-by reports of the table kept as columnar files in the file store
	// (genix-orm/dataframe, DATAFRAMES.md), each partition with its own files. The table needs a
	// partition column and one integer key; the reads compact them (DataFrame.CompactOn), or
	// CompactDataFrames.
	DataFrames []DataFrame
	// Computed declares the table-struct columns that have no record field: their value is a method of
	// the record, so a value derived from another column (the product IDs of the sale lines) can feed
	// an index without being stored twice. See ComputedCol.
	Computed []ComputedCol
	// ExpandedSlices are integer slice columns stored as one scalar column per element (MariaDB only):
	// db.Cols(e.Purchases.Expand(7)) stores purchases_0 … purchases_6. See db.Increment.
	ExpandedSlices []Coln
}

// LogStorage is how a TableSchema.Log table is kept. On MariaDB it is a MyRocks table (ENGINE =
// ROCKSDB): an LSM tree with compressed files instead of InnoDB's pages, its writes skip RocksDB's
// write-ahead log (a crash may lose the last unflushed rows, which a log can afford), and the rows
// older than RetentionDays are dropped by compaction (MyRocks' ttl_duration) instead of by DELETEs.
// The server needs the RocksDB plugin; the deploy fails when it is missing rather than create the
// table as InnoDB, where the rows would never expire.
type LogStorage struct {
	// RetentionDays is how long a row is kept, counted from its write. At least 1.
	RetentionDays int
}

// ComputedCol binds a table-struct column with no record field to a record method:
//
//	{Col: e.DetailProductIDs, From: db.Cols(e.Lines), Value: db.Compute((*SaleOrder).DetailProductIDs)}
//
// The column is never written, read or deployed. Only a multi-column TypeCacheGroup can name it, since
// that index stores hashes computed from the record in memory; every other use is rejected when the
// table compiles. A query on it must be served by one of those index groups.
type ComputedCol struct {
	Col Coln
	// From are the stored columns the value is derived from: an update that writes any of them
	// recomputes the index groups of the computed column.
	From  []Coln
	Value *ComputedValue
}

// ComputedValue is a record method compiled for ComputedCol.Value.
type ComputedValue struct {
	RecordType reflect.Type
	ValueType  reflect.Type
	Read       func(recordPointer unsafe.Pointer) any
}

// Compute compiles a record method for ComputedCol.Value: db.Compute((*SaleOrder).DetailProductIDs).
// It must be pure, it is called on every write of the record.
func Compute[RecordT any, ValueT any](method func(*RecordT) ValueT) *ComputedValue {
	return &ComputedValue{
		RecordType: reflect.TypeFor[RecordT](),
		ValueType:  reflect.TypeFor[ValueT](),
		Read:       func(recordPointer unsafe.Pointer) any { return method((*RecordT)(recordPointer)) },
	}
}

// DataFrame is one group-by report of a table: one file per value of Keys, one row per value of Rows
// in it, holding the Sums of the records with those values and, with Count, how many they are. It is
// declared either by the record's columns (one row per record; a soft-deleted record, status 0, is in
// no file) or by a ToFrames method (0..N rows per record), never both.
type DataFrame struct {
	// Name: a-z, 0-9 and '-'. It names the frame's folder.
	Name string
	// Keys are 1 to 3 integer columns, non-negative: which file a record goes to.
	Keys []Coln
	// Rows are 1 to 3 integer columns, non-negative, the widest group first: which row of its file.
	Rows []Coln
	// Sums are the integer or float columns each row adds up.
	Sums  []Coln
	Count bool
	// ToFrames declares the frame by a method of the record instead of its columns:
	// db.ToFrames((*SaleOrder).ToSaleSummaryFrames). See dataframe/projection.go.
	ToFrames *dataframe.Projection
	// Version is part of the frame's shape: bump it when the logic of ToFrames changes, which rebuilds
	// the frame.
	Version int
	// UseZeroSumsMask writes a byte per file saying which summed columns hold anything, so a column
	// empty in a whole file costs nothing. At most 8 summed columns (the Sums, then the count).
	UseZeroSumsMask bool
	// CompactOn makes a read compact the partition it reads, before answering, once Records records
	// changed since the last compaction or Seconds passed since it. Zero: only CompactDataFrames does.
	CompactOn CompactOn
	// Part is an integer column kept in the aggregate table's partition_id instead of its packed key:
	// partition_id = the table's partition << the Part's bits | the Part value. Every read must filter
	// on it (Equals or Between). A ToFrames frame tags it frame:"part,<bits>". Only pgdriver and
	// mariadbdriver keep it.
	Part Coln
	// UseInt64Part makes partition_id a BIGINT. Without it the table's partition and the Part share 31 bits.
	UseInt64Part bool
	// UseWeekSpread takes the Part as an int16 UnixDay and keeps one aggregate row per epoch week, each
	// summed column spread over 7 nullable columns (<sum>_1 … <sum>_7, Monday first). Reads still answer
	// one row per day. The Part's bits are then the week's (13 bits reach ~2126).
	UseWeekSpread bool
	// UseFileCache keeps each file a ReadChanged encodes in its file mark (mariadbdriver only), served
	// to the next client while the file has not changed: a first load reads the cached files instead of
	// the aggregate rows. A file is cached once it changed more than TargetLag (2 minutes) ago, so the
	// files still changing (today's) are not rewritten on every read.
	UseFileCache bool
	// DerivedFrom makes the frame derived from another frame of the table (by name; one declared by
	// ToFrames): no aggregate table and nothing on the write path. Each of the source's rows is turned
	// into a row of this frame by Derive, the rows landing on one row are summed, and the files go out
	// through ReadChanged only, cached with UseFileCache. Its Part and Keys are the source's (same field
	// names and widths), so a derived file changes exactly when its source file does and reuses its
	// marks. Bump Version when Derive's logic changes. mariadbdriver only.
	DerivedFrom string
	// Derive is the derived frame's function: db.DeriveFrame(func(source *SaleSummaryFrame, derived
	// *SaleQuantityFrame) bool { … }).
	Derive *dataframe.Derivation
	// Shared makes this table one writer of a frame several tables write (db.SharedFrame): the frame
	// takes its Name, its flags and its layout Version from it, and this table declares only its
	// ToFrames, its Version (its ToFrames logic) and OwnedRows. mariadbdriver and pgdriver only.
	Shared *SharedFrame
	// OwnedRows are the values of the shared frame's OwnerRow this table writes: a line holding another
	// value fails its write, and a rebuild of this table deletes and recomputes only its rows.
	OwnedRows []int64
}

// DeriveFrame compiles a DataFrame.Derive function: it receives one row of the source frame (S, the
// source's ToFrames struct) and fills the derived row (D, a struct tagged as a ToFrames one), whose Part
// and Keys come filled from the source. It returns false to leave the row out. It must be pure.
func DeriveFrame[S any, D any](derive func(source *S, derived *D) bool) *dataframe.Derivation {
	return dataframe.DerivationOf(derive)
}

// CompactOn is when a read compacts the DataFrame partition it reads (dataframe/compact.go).
type CompactOn = dataframe.CompactOn

// ToFrames compiles a record's ToFrames method for DataFrame.ToFrames: it appends the record's lines
// to the slice it is given and returns it, as structs whose fields are tagged frame:"key",
// frame:"row", frame:"sum" or frame:"part". It must be pure: it is called on the record before and after each
// write. A rebuild hands it one reused buffer, so it must not keep the slice.
func ToFrames[R any, F any](method func(*R, []F) []F) *dataframe.Projection {
	return dataframe.ProjectionOf(method)
}

// GenericRecordSchema declares which columns fill the generic by-IDs shape. Name is required; the
// rest are optional. ID and Status are not listed: they are always the table's single key column
// and its "status" column, resolved automatically.
type GenericRecordSchema struct {
	Name Coln // string  — the display label
	S1   Coln // string  — optional secondary text (e.g. SKU, document number)
	S2   Coln // string  — optional
	N1   Coln // integer — optional numeric (e.g. price, foreign key)
	N2   Coln // integer — optional
}

func (schema GenericRecordSchema) IsEmpty() bool {
	return schema.Name == nil && schema.S1 == nil && schema.S2 == nil && schema.N1 == nil && schema.N2 == nil
}

// GenericRecord is the flat, table-agnostic row returned to the client. Short json tags keep the
// payload small, which is the whole point of this endpoint. ID keeps its capitalised name and upd/ss
// are required by the frontend by-ID cache contract (IMinimalRecord).
type GenericRecord struct {
	ID     int64  `json:"ID"`
	Name   string `json:"nm,omitempty"`
	S1     string `json:"s1,omitempty"`
	S2     string `json:"s2,omitempty"`
	N1     int64  `json:"n1,omitempty"`
	N2     int64  `json:"n2,omitempty"`
	Status int8   `json:"ss,omitempty"`
	// Updated carries the record's slot tick as the client holds it (db/cache), not its own write
	// time: by-IDs reads are the one path where "upd" means "the tick this record was validated at".
	Updated int32 `json:"upd,omitempty"`
}

// RecordGroup is a set of records sharing one index-group hash, plus the label the client stores
// to decide whether its cached copy is still fresh.
type RecordGroup[T any] struct {
	IndexID          int16   `json:"ig"`
	GroupHash        int32   `json:"id"`
	IndexGroupValues []int64 `json:"igVal"`
	Records          []T     `json:"records"`
	// LastWrite (SUnixTime) is when the group's latest write landed; 0 while the group is still
	// settling, which no later sync matches, so the client refetches it.
	LastWrite int32 `json:"lw"`
}
