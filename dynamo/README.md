# `db` — a tiny statically-typed DynamoDB ORM

Inspired by the genix ScyllaDB ORM (`genix/backend/db`), trimmed down for the
demo's single-table DynamoDB store. You declare a table as two Go structs and a
`GetSchema()`; the ORM derives the physical keys, runs the queries, and marshals
rows — all with compile-time-checked column references.

Coding agents: `skill/SKILL.md` is the usage guide for an agent (a Claude Code skill). Symlink it
into a project's `.claude/skills/genix-dynamo-orm`.

## Storage model: keys + one binary blob

Every item contains **only**: the key columns (`pk`, `sk`), the index columns
(`h1`/`r1`..`h10`/`r10`), a single binary column **`d`** holding the whole
record serialized with [`colbin`](https://github.com/ivanjoz/colbin) (a columnar binary codec),
and the number **`ver`**, the managed `Version` that every write raises and
`Modify`'s conditional write compares. Nothing else is a top-level attribute.

```
{ pk, sk, h1?/r1?..h10?/r10?, d, ver }
```

This keeps the table schemaless — adding a record field never changes the item
shape or needs a migration — and matches genix persisting complex values as a
colbin blob. The trade-off: DynamoDB can't see inside `d`, so a predicate on a
non-key field is applied **in memory after decode** (see the planner below).

## The physical table it targets

One table, created by the application (the ORM never creates tables; `Slots`
lists the GSIs to declare): base key `pk` (**Number**) + `sk` (**Binary**) and ten
**sparse GSIs**, each with its own hash and range attribute:

| Slot          | GSI                    | Hash (Number)  | Range (Binary) |
| ------------- | ---------------------- | -------------- | -------------- |
| `G1`..`G10`   | `gsi-1`..`gsi-10`      | `h1`..`h10`    | `r1`..`r10`    |

Sparse means an item only enters a GSI when its schema fills that slot, so
unused slots cost nothing (on-demand billing: no writes, no storage). Every GSI
projects the whole item, so each write of a record pays one GSI write per slot
its entity declares.

## Table IDs: every key starts with 8 digits

Each entity owns an 8-digit **TableID** (`10_000_000..99_999_999`): `Schema.TableID`,
or `HashTableID(Entity)` (FNV-1a 32 folded into that range) when left at 0. It is
the prefix of every key the entity writes:

```
pk = TableID ‖ partition columns, zero-padded decimals          (Number)
hN = TableID ‖ index partition columns, zero-padded decimals    (Number)
```

The range keys (`sk`, `rN`) carry no TableID: they are always read under a hash
that does.

Each integer column is padded to the decimal width of its `Size(bits)`
(`Size(16)` → 5 digits, `Size(32)` → 10), so `pk = TableID * 10^w + partition`.
The TableID never has a leading zero and every width is fixed per schema, so two
tables can never produce the same key. Partition columns are therefore
**integers only**, and the pk must fit DynamoDB's 38 digits (checked at compile).

Two entities on one TableID — a hash collision, or a copied explicit ID — panic
at boot. Pin an explicit `TableID` to resolve it, or to keep the data in place
when renaming an `Entity`.

`EntityOfItemKey(pk, sk)` reads it back: the entity owning a raw item, for code
that sees DynamoDB requests rather than records (a proxy authorizing writes per
entity). Sequence items (pk 0) are attributed by the TableID their sk starts with;
`ReserveIDs` sequences belong to no entity.

## The core idea: order-preserving binary keys

A composite range key concatenates several columns into one DynamoDB binary,
which DynamoDB compares byte by byte as unsigned values. Strings go in verbatim
(UTF-8); **numbers are encoded as fixed-width big-endian bytes**, so for equal
widths bytewise comparison equals numeric comparison — which is what makes
`BETWEEN` / `>` / `<` work on a composite sort key.

**Fixed width** per column, declared with `.Size(bits)` (1..64, the same unit as
genix-orm/db's `Size(bits)`): the key stores `ceil(bits/8)` bytes, and values
`>= 2^bits` are rejected: `Size(20)` is 3 bytes that still cap at 2^20 - 1.

```
EncodeOrderedUint(1700000000, 4) < EncodeOrderedUint(1800000000, 4)   // bytewise
```

Parts are joined with the byte `0x00`, the lowest one, so a shorter string sorts
before a longer one that extends it; a number part may hold any byte, its fixed
width delimits it. **String key parts must not contain `0x00` nor `0x01`** (the
byte after the separator, the upper bound of a prefix range): `buildCompositeKey`
panics on them. Key numbers must be `>= 0` (negatives panic, as in genix).

Inside the ORM the keys are Go strings (a string holds any bytes); they become
`[]byte` only in the AttributeValue (`binaryKeyAttr` / `binaryKeyText`).

## Declaring a table

The record is a plain struct (colbin identifies fields from the Go type on both
encode and decode, so no tags are needed); only the table struct embeds
`dynamo.Model`.

```go
type Product struct {
    ID         string  `cb:"1"`
    CategoryID int32   `cb:"2"`
    Brand      string  `cb:"3"`
    Price      int64   `cb:"4"`
    Created    int64   `cb:"5"`
    TagIDs     []int32 `cb:"6"`
}

type ProductTable struct {
    dynamo.Model[ProductTable, Product]
    ID         dynamo.Col[ProductTable, string]
    CategoryID dynamo.Col[ProductTable, int32]
    Brand      dynamo.Col[ProductTable, string]
    Price      dynamo.Col[ProductTable, int64]
    Created    dynamo.Col[ProductTable, int64]
    TagIDs     dynamo.ColSlice[ProductTable, int32]  // element type, as in genix-orm/db
}

func (t ProductTable) GetSchema() dynamo.Schema {
    return dynamo.Schema{
        Entity: "prod",                                       // TableID = HashTableID("prod"), pk = TableID
        Keys:   dynamo.Cols(t.ID),                            // -> sk: the record's key
        Indexes: []dynamo.Index{
            {Slot: dynamo.G1, Keys: dynamo.Cols(t.CategoryID.Size(16), t.Price.Size(40))}, // sorted by category, price
            {Slot: dynamo.G2, Keys: dynamo.Cols(t.Brand)},                                // sorted by brand
            {Keys: dynamo.Cols(t.TagIDs.Size(32))},                                       // fan-out: Contains(TagIDs, ...)
        },
    }
}
```

Derived attributes per item, for a TableID of `12345678` (plus `d` = colbin blob
of the whole record):

```
pk = 12345678                                    (number: no Partition, the TableID alone)
sk = ID                                          (Keys, order-preserving composite)
h1 = 12345678                                    (number: the GSI's partition, the entity's by default)
r1 = CategoryID#Price#ID                         (its Keys, then the base Keys left out)
h2 = 12345678
r2 = Brand#ID
d  = colbin.Marshal(product)                     (binary)
```

### `Keys` is the record's identity and its base range

`pk + sk` identify a record: `Get`/`Delete` take the `Keys` values, and a `Put`
with different ones writes another item. The `sk` is also the base table's range
and order dimension. So a key column is chosen for two reasons at once:

- **Identity** — the usual case is `Keys: dynamo.Cols(t.ID)`.
- **Ranges** — a range on a field (`Created` between two dates) through the base
  table needs that field in `Keys`, before the ID: `Cols(t.Created.Size(32), t.ID)`.
  The cost is identity: a `Get` then needs `Created` as well, and changing
  `Created` means `Delete` + `Put`. A GSI gives any other column a range without
  touching the identity.

### A GSI is a second sorted copy

A slot `Index` is the record sorted another way: its `Keys` are the GSI range,
followed by the base `Keys` they leave out (so every range value is unique and
the order is total). It serves an `Eq` on a leading run of those columns and then
one range, exactly like `sk`. One GSI therefore covers every prefix of its Keys:
`(ClientID, Fecha)` answers `Eq(ClientID)`, `Eq(ClientID).Between(Fecha)` and
`Between(ClientID)`.

Its hash is the entity's `Partition` (an `Eq` on each column), unless the Index
declares a `Partition` of its own (integers, like the base one): spread a hot
index, or partition it unlike the base table —
`{Slot: G1, Partition: Cols(t.CustomerID.Size(32)), Keys: Cols(t.Created.Size(32))}`
reads one customer across every store. Without any partition the whole entity
shares one hash: the same throughput ceiling as its base table.

`Partition` is optional; without it the whole entity is one pk (the TableID).
Declare one for a large entity that is always read per tenant/store/slot, so its
reads and writes spread over DynamoDB partitions. A leading `Keys` column narrows
a read the same way through an sk prefix, so a partition is a throughput choice,
not a query one. `Contains` needs an equality on every Partition column.

```go
// orders: always read per store, listed by date
Partition: dynamo.Cols(t.StoreID.Size(16)),               // pk = TableID ‖ StoreID (5 digits)
Keys:      dynamo.Cols(t.Created.Size(32), t.ID.Size(24)), // sk = enc(Created) 00 enc(ID)
```

## Fan-out indexes: query a slice by element (`array_index.go`)

DynamoDB can't index inside a list, so an `Index` whose `Keys` hold a
`ColSlice` fans the record out into hidden rows, one per distinct element, which
the ORM keeps in sync. The row sk is the index `Keys` with the slice replaced by
the element, then the base sk:

```
pk = base pk ‖ the slice field's cb id, 3 digits          (number: 12345678006)
sk = composite(index Keys, slice → element) + 00 + base sk
d  = the record blob, only with FullCopy: true
```

```go
// orders of a store holding product 5, updated after a moment (a SUnixTime): one exact sk range
Indexes: []dynamo.Index{{Keys: dynamo.Cols(t.ProductIDs.Size(32), t.Updated.Size(32))}},
Orders.Query().Eq(Orders.T.StoreID, 7).Contains(Orders.T.ProductIDs, 5).Gt(Orders.T.Updated, sinceSUnixTime).Exec(&out)
Orders.Query().Eq(Orders.T.StoreID, 7).Eq(Orders.T.ProductIDs, 5).Exec(&out) // Eq on a ColSlice = Contains of one value
```

- **Declaration:** an `Index` with no `Slot` and exactly one `ColSlice` among its
  `Keys`, anywhere in the list (`Cols(ProductIDs, Updated)` or
  `Cols(Channel, Tags)`). The handle is a `ColSlice[T, E]` with `E` the
  **element** type (as in genix-orm/db), checked against the record field.
  Elements are integers declaring `.Size(bits)`, or strings, and the field must
  carry a `cb:"N"` tag (1..999): that stable id, not the Go name, names its rows,
  so a slice field takes **one** fan-out index. The other `Keys` are scalar key
  columns, as in a GSI.
- **Contains** (or `Eq` on the `ColSlice`) matches records holding ANY of the
  values: one Query per value, a record matching several comes back once,
  results come value by value. It needs an equality on every Partition column
  (the rows live under the base pk) and on every index `Keys` column before the
  slice. The columns after it take ranges, and once they are all pinned the base
  `Keys` do too (`Contains(...).BeginsWith(ID, "sku")`). One Contains per query;
  the dynamic `QueryRecords` does not accept it.
- **Changing an index's `Keys`** changes the row sk of existing data, and there
  is no rebuild yet. Re-putting the records does not fix it: a write diffs both
  versions with the new shape, so it neither rewrites keys-only rows nor deletes
  the old-shape ones. `Cols(Slice)` alone keeps the pre-`Index` (`ArrayIndexes`)
  row format byte for byte.
- **A scalar `Keys` column that changes** (e.g. `Updated`) moves every element
  row on each write that changes it: a delete and a put per element. Prefer
  columns that never change, like `Created`.
- **Keys only (default)** — a row is `{pk, sk}`. Contains reads the matching
  base records with a second `BatchGetItem`. A write that leaves the slice and
  the scalar index columns alone writes no rows.
- **`FullCopy: true`** — each row also carries `d`, so Contains is one Query,
  at the price of rewriting every element row on every write of the record.
- **Sync on write:** `Put`/`PutMany` read the stored version (consistent
  `BatchGetItem`), diff its rows against the new ones and write new rows →
  base item → stale rows. `Delete` reads the stored version and deletes its rows
  after the item. `PutIfAbsent` writes the rows after the conditional put, since
  written first they could index a record that loses the race.
- **Crash / race safety:** that order leaves extra rows, never a missing one,
  and Contains re-checks every record it returns against the row that led to it
  (the record must still write that exact row: same element, same scalar index
  columns), so an extra keys-only row never becomes a result. A stale FullCopy row
  carries its own stale slice and can't be told apart until the next write of
  that record.

A row pk is 3 digits longer than any base pk of its table, so they never meet,
and rows carry no `hN`/`rN`, so they never show in a GSI query.

## Local indexes: a second sort order, read consistently (`local_index.go`)

A DynamoDB LSI can only be declared when the table is created, and every entity
shares one table that already exists. `{Type: TypeLocal, Keys: ...}` gives the
same access path with the fan-out machinery: **one hidden row per record** in
the record's own partition.

```go
Indexes: []dynamo.Index{
    {Type: dynamo.TypeLocal, Keys: dynamo.Cols(t.NameHash.Size(32))},
},

found, err := Products.Query().Eq(Products.T.NameHash, hash).Consistent().First(&product)
```

```
pk = base pk ‖ the first Keys column's cb id (3 digits)
sk = composite(index Keys) + 00 + base sk
d  = the record blob, only with FullCopy
```

- **Planned like a GSI:** an `Eq` on a leading run of its Keys, then one range;
  the base Keys follow. It competes with the base table and the GSIs, and loses a
  tie to both.
- **Consistent:** the rows are base-table items, so `Consistent()` works (a GSI
  rejects it). A lookup right after a write sees that write.
- **Cost:** a write whose index Keys changed puts the new row and deletes the old
  one; an unchanged key writes nothing extra. Keys-only rows read their records
  in a second BatchGetItem; `FullCopy` answers in one Query and rewrites the row
  on every write.
- **Rules:** scalar Keys only (a ColSlice is a fan-out index), no `Slot`, no
  `GroupBy`, and the first Keys column needs a `cb` tag: its id names the rows,
  so it can't be the first column of another hidden-rows index.
- Same crash safety as fan-out rows: extra rows are possible, reads re-check
  them. Records written before the index was declared have no row: re-`Put` them
  once.

## zstd-compressed records (`blob.go`)

`Schema.CompressZstd: true` stores the record's `d` blob as zstd(colbin) instead of colbin. Every
read and write path goes through `encodeBlob` / `decodeBlob`, so nothing else changes: keys,
indexes, `Modify`, the write cache and `ReprocessBlobs` work the same. Use it for tables of large,
repetitive text (logs, documents), where it shrinks items ~10x; it costs CPU on every read and write.

- The encoding is deterministic, so `Modify` still detects an unchanged record by comparing blobs.
- All of an entity's blobs must match the flag: switching it on an existing table needs its data
  rewritten. There is no fallback that reads the other format.

## Auto-increment IDs (`sequence.go`)

Set two fields on the schema and the ORM assigns the record's integer `ID` on
write when it is still zero:

```go
type Invoice struct {
    ID      int64      // filled by the ORM
    Number  string
    Created int64
}

func (t InvoiceTable) GetSchema() dynamo.Schema {
    return dynamo.Schema{
        Entity:                     "inv",
        Keys:                       dynamo.Cols(t.ID.Size(48)),
        UseAutoincrement:           true,   // fill ID on Put/PutMany when zero
        AutoincrementRandomPadding: 3,       // low 3 digits are random
    }
}

inv := Invoice{Number: "A-1", Created: now}
Invoices.Put(&inv)   // inv.ID is now e.g. 1_837 (sequence 1, random 837)
```

How it works — modeled on genix's `sequences` table / `GetCounter`, adapted to
DynamoDB:

- Each entity has one counter item in the shared table:
  `pk = 0`, `sk = "<TableID>"`, `cv = <current value>` (native number).
  No entity can produce pk 0 (a TableID has 8 digits), so no `Repo.Scan` ever
  returns them, and renaming an `Entity` with a pinned TableID keeps its counter.
- A write reserves the whole batch in **one** `UpdateItem` with an atomic
  `ADD cv :n` and `RETURN UPDATED_NEW`. The increment and the read of the
  reserved high-water mark are a single round-trip — no read-modify-write window
  for two writers to race. DynamoDB treats a missing attribute as `0`, so a fresh
  sequence starts at `1` with no seeding step.
- The reserved value goes in the high digits, a random value in the low
  `AutoincrementRandomPadding` digits: `id = sequence*10^padding + random`.
  Because each sequence value owns a disjoint `[seq*10^p, seq*10^p + 10^p)`
  interval, IDs are **always unique** — the random padding just makes them
  non-consecutive (harder to enumerate) and adds a collision margin. Padding `0`
  gives plain `1, 2, 3, …`.

`dynamo.ReserveIDs(name, count)` exposes the raw reservation directly (genix's
`GetAutoincrementID`) when you need IDs before building records, or a sequence
not tied to an entity.

`repo.GetAutoincrementValue()` reads an entity's counter (the last value handed
out, `0` if none) and `repo.SetAutoincrementValue(v)` moves it to an absolute
value, returning the previous one (genix's `SetCounterValue`). The next ID uses
`v+1`. Moving it below an ID in use re-issues that ID, and `Put` is an upsert.

Requirements: the record/table must declare an integer field named `ID`; padding
is `0..9`. Both are checked at compile time (`NewRepo` panics otherwise).

## By-IDs cache (`cache_by_ids.go`, protocol in `db/cache`)

It answers "give me records [12, 87, 412] of partition 5" with only the ones
that changed since the value the client holds, which is what genix-ui's
cache-by-ids sends (the `cc` parameter, `DecodeCachedIDsRequest`). The protocol
(slot files, ticks, request) is `db/cache`'s, shared with the scylla driver;
dynamo brings the base pk, the write hook and the BatchGetItem.

```go
type Story struct {
    ProjectID int32  `cb:"1"`
    ID        int32  `cb:"2"`
    Name      string `cb:"3"`
    Updated   int32  `json:"upd" cb:"4"` // managed by the ORM (delta.go): a SUnixTime
    Version   int16  `json:"ver,omitempty" cb:"-"`
}

func (t StoryTable) GetSchema() dynamo.Schema {
    return dynamo.Schema{
        Entity:     "story",
        Partition:  dynamo.Cols(t.ProjectID.Size(32)), // none, or one integer column
        Keys:       dynamo.Cols(t.ID.Size(32)),        // exactly one integer column
        CacheByIDs: true,
    }
}

dynamo.SetFileStore(store) // at boot: where the slot files live (file_store.go, an S3 bucket)
request, err := dynamo.DecodeCachedIDsRequest(ccParameter)
changed, err := Stories.QueryCachedIDs(request) // []CachedPartition[Story]{{Partition, Records}}
```

- **Slots and files.** A record belongs to slot `uint8(ID)`. Each partition has,
  per year cycle, one 768-byte file in the `FileStore`, key
  `ids-cache/<cycle year>/<base pk>`, holding 256 uint24 year ticks: the last write to each
  slot. A missing file reads as zeros.
- **Year ticks.** A cycle starts on January 1 at 07:00 UTC. A tick counts
  2 seconds from it, one per SUnixTime unit: 0 unknown, 1 no write this cycle
  (stored 0), ≥ 2 `Updated − cycleStart + 2` (cycleStart as a SUnixTime). A leap
  year fits a uint24. The client holds a tick as an Updated value
  (`cycleStart + t − 1`) and converts it back (`upd − cycleStart + 1`); a value
  of a past cycle converts to 0, so every record is read once more each
  January 1, with no job.
- **Write:** `Put`/`PutMany`/`PutIfAbsent`/`Delete`/`Modify` write the records,
  then each touched file is read with its ETag, its slots raised to
  `max(stored, tick)`, and written back with `If-Match` (`If-None-Match: *`
  when missing), retried with jitter on a lost race. A file already that new
  isn't written. A write stamped in the previous cycle lands in that cycle's file.
- **Read:** one GET per requested partition (10 in parallel), then one
  consistent BatchGetItem of the IDs whose held tick differs from their slot's.
  Returned records carry `toUpdated(slot tick)` in `Updated` — or **0 while the
  tick is less than `slotTrustTicks` (4 ticks, 8 s) old**: a write stamped
  inside it may still land, so it isn't trusted, and the client's next
  revalidation reads the record again. A request whose cycle year isn't the
  server's has every tick ignored.
- Raising the slot after the write keeps it race-free: a reader that sees the
  new tick reads the new record (the read is consistent); one that sees the old
  tick only makes the client ask again.
- A write refetches the whole slot (IDs 256 apart, in that partition). The
  client sends one tick per slot, the lowest it holds, so a slot whose records
  disagree is read whole once and then agrees.
- **Wire format** (`DecodeCachedIDsRequest`), base64 (`utils.Base64`): `[cycle year − 2000: u8]`
  `[partition count: uvarint]`, then per partition, ascending: `[partition
  delta: uvarint] [slot count: uvarint] ([slot: u8][tick: u24 LE])* [ID count:
  uvarint] [ID delta: uvarint]*`. `db/cache/testdata/year_tick_vectors.json` pins it for
  both sides (genix-ui's `cache-by-ids.wire.ts`).

## Managed fields (`delta.go`)

- **`Version int16 json:"ver,omitempty" cb:"-"`**, required on every record:
  outside the blob, as the item attribute `ver`. Every write raises it by one
  (wrapping to 1 after 32767). A table with no hidden rows and no GroupBy raises
  it inside DynamoDB (`SET ver = if_not_exists(ver, 0) + 1`), reading nothing; the
  others read the stored version and write conditioned on it. `InsertMany` and
  `PutIfAbsent` write version 1. The client compares versions by equality.
- **`Updated int32 json:"upd"`**, optional (required with `CacheByIDs` and
  DataFrames): the write time as a **SUnixTime** (`(unix − 1e9) / 2`, 2-second
  ticks), stamped on every write from `dynamo.Now`. Never set it yourself.
- **`crt`**, on every item, no struct field: the record's creation, a SUnixTime
  (its first `Updated`; the clock on a table without one). An insert writes it; a
  write over a stored item keeps the stored one (`if_not_exists`); reprocessing
  copies it. Records stored before the ORM managed it get it from
  `BackfillCreated(write)` (one-off, a Controller method).
- **`cgl`**, only on a table with DataFrames: the changelog (see DataFrames).

## Delta sync (`delta.go`, `delta_log.go`; the log files and rules in `db/cache`)

`Delta()` answers "the records written since the part of the change log I hold",
which is what genix-ui's delta cache (`GetHandler`, `?up=<bucket>.<bytes>...`) asks.

```go
type Customer struct {
    ID       int32   `cb:"1"`
    Status   int8    `json:"ss" cb:"2"`
    Version  int16   `json:"ver,omitempty" cb:"-"`
    Metadata *string `json:"mdt,omitempty" cb:"-"` // required by a TypeDelta index
}

Indexes: []dynamo.Index{{Type: dynamo.TypeDelta, Keys: dynamo.Cols(t.Status)}},

dynamo.SetFileStore(store)                          // at boot: the logs are files of the file store
Customers.Query().Delta(cursor, 1).Exec(&out)        // cursor: DeltaCursor{bucket: bytes held}; empty = first sync
Customers.Query().DeltaList(1).Exec(&out)            // the listing alone, for a handler that needs the records
```

- **The change log.** Every write appends, after the records are written, one
  entry per record to an S3 file per delta index, pinned value and 10-minute
  bucket (`bucket = SUnixTime / 300`): `delta-log/<base pk>/<tag>/<pinned
  values…>/<bucket>`, the tag being the cb ids of the index Keys. The appends of
  one call run in parallel, within 20 s, through `FileStore.AppendBytesToFile`
  (a native append on S3 Express; a GET + conditional PUT on a general purpose
  bucket). An entry is a bit-packed record: a 2-bit header, the deleted bit and
  the **log ID**. A soft delete (Status 0), a hard Delete, or a pinned value the
  record left is a deleted entry: the client drops the record with no read.
- **The log ID** names the record: the index Keys that are not pinned (every Key
  when all are pinned), signed integers packed into at most 53 bits, so a
  JavaScript number holds it. A string Key or a wider pack panics at compile.
- The **last Key, unless it is a ColSlice, is the sync filter column**:
  `Delta(cursor, values...)` keeps only those values on a first sync; a later
  sync reads the log, where a record set to Status 0 is already a deleted entry.
  A view that keeps deactivated records lists itself whole: `DeltaList` plus a
  `DeltaReplaceMetadata()` record.
  The **other Keys are pinned**: Delta needs an Eq on each, or a Contains of
  exactly one value on its ColSlice. `Cols(t.ModuleIDs.Size(8), t.Status)` serves
  `Query().Contains(ModuleIDs, 3).Delta(cursor, 1)`.
- **`Delta()` goes last.** It picks the delta index whose pinned Keys all have an
  Eq or a Contains, the most specific when several fit (a tie fails).
- **First sync, or replace** (an empty cursor; one more than 7 days of buckets
  behind; more than 144 files to read): the view is listed — the base table, or
  keys-only hidden rows (`pk = base pk ‖ cb id`, `sk = <pinned> 00 <base sk>`) when a
  pinned column is neither a partition column nor a leading Keys prefix — plus
  the current file, and the previous one while it is unsealed.
- **Later sync:** the held buckets and the current one are read (a ListFiles
  finds the ones in between when the client is more than one bucket behind),
  each past the bytes the client holds. The last entry per log ID wins; the named
  records come from one consistent BatchGetItem, deleted ones are left to the
  client.
- **Metadata records** end every Delta result, one per file read: a record whose
  last log-ID column holds −bucket and whose `Metadata` is the Safe85 of `[flags]
  [bucket] [log-ID column bits] [file content]`, flags 1 = 64-bit scale,
  2 = replace (the response holds the whole view), 4 = sealed (the bucket ended
  30 s ago or more: the client forgets its cursor entry). genix-ui decodes them
  in `cache/delta-log.wire.ts`.
- **`DeltaReplaceMetadata()`** is the Metadata of a route with no log behind it
  (rows from another system, GroupBy counters): it answers its whole view plus
  one record carrying it, replace and sealed, and the client drops what it holds
  and did not get.
- The files need a lifecycle rule (8 days on `delta-log/`): nothing reads them
  after the 7-day replace limit.

## GroupBy counters (`group_by.go`)

An Index declaring `GroupBy` keeps, per base partition and per distinct value of
its Keys (the group), one counter: the record count and the sum of each GroupBy
column. A grouped read is one Query over the counters, never over the records.

```go
{Slot: dynamo.G1, Keys: dynamo.Cols(t.Channel, t.Status.Size(8)),
    GroupBy: dynamo.Cols(t.Total, t.Weight)},
{Keys: dynamo.Cols(t.Tags), GroupBy: dynamo.Cols(t.Total)},                // per element
{Keys: dynamo.Cols(t.CustomerID.Size(32)), GroupBy: dynamo.Cols(t.Total)}, // counters only

groups, err := Orders.QueryGroups(Orders.T.Channel, Orders.T.Status).Eq(Orders.T.StoreID, 7).Exec()
groups[0].Count; groups[0].Sum(Orders.T.Total); groups[0].SumFloat(Orders.T.Weight)
```

```text
pk   = base pk ‖ 000
sk   = g<cb ids of the Keys> 00 <group key>  e.g. g005.006 00 web 00 <Status byte>
c    = record count            sNNN = sum of the column with cb id NNN
d    = a record holding only the group Keys (Group.Key)
```

- **Diff on write.** Every write already reads the stored version. The groups
  of the stored and the written version are diffed: a group in both moves its
  sums by `new - old`, a group only written gains the record (`c +1`), a group
  only stored loses it (`c -1`). The deltas are merged per counter over the call
  and ADDed after the base items land, one UpdateItem per counter, 10 in parallel
  (each touches its own item and an ADD commutes). A record with
  `Status == 0` counts in no group, so a soft delete leaves them all.
- **Floats** are summed as `int64(round(v * 1e6))`, so adding and subtracting
  the same value is exact. A value outside ±9.2e12 fails the write.
- **Counters are never deleted by a write.** An emptied group stays with `c = 0`
  and reads skip it. A rebuild deletes the counters no record produces that still
  hold a count or a sum (a GroupBy no longer declared, a drifted group).
- **No change log.** A client cache of counters is answered whole on every sync,
  with `DeltaReplaceMetadata()` (see Delta sync).
- **Best-effort, rebuilt from the records.** No transaction ties the ADD to the
  base write: two plain Puts racing on one record, a crash between the two, or a
  retried ADD drift a counter. `PutManyIfVersion`/`Modify` winners are exact,
  because their condition proves the stored read. `Reprocess` (see Reprocessing)
  recomputes the counters, rewrites only those that differ and deletes the non-zero
  ones no record produces. It is the backfill after adding a GroupBy, a column or
  changing its Keys, and the cleanup after removing one.

## DataFrames (`data_frame.go`, `data_frame_backend.go`, `data_frame_query.go`)

A DataFrame is a group-by aggregate of a table kept as columnar files in the
FileStore (S3 Express, or a general purpose bucket in compatibility mode): one
file per value of its Keys, one row per value of its Rows columns, with the Sums
of the records that hold it. Where a GroupBy keeps one counter per group, a frame
keeps a whole table of rows per file, read in one GET.

```go
DataFrames: []dynamo.DataFrame{
    {Name: "enrollment-report", Keys: dynamo.Cols(t.Year, t.ProgramID), Rows: dynamo.Cols(t.EmployeeID),
        Sums: dynamo.Cols(t.RecordedMinutes, t.Points)},             // Count: true adds a record count
    // Several Rows Cols, the widest group first: one row per department × employee, nested in
    // the file like folders (each department once, its employees under it)
    {Name: "year", Keys: dynamo.Cols(t.Year), Rows: dynamo.Cols(t.DepartmentID, t.EmployeeID),
        Sums: dynamo.Cols(t.Points)},
},

rows, err := Enrollments.QueryFrame("enrollment-report").Eq(Enrollments.T.Year, 2026).Exec()
rows[0].Key.ProgramID; rows[0].Key.EmployeeID; rows[0].Sum(Enrollments.T.Points)
rows, err = Enrollments.QueryFrame("enrollment-report").Between(Enrollments.T.Year, 2025, 2026).
    Eq(Enrollments.T.ProgramID, 3).Fresh().Exec()                     // as the records are now
body, err := Enrollments.QueryFrame("enrollment-report").Eq(Enrollments.T.Year, 2026).
    ExecChanged(req.Params["g"], req.Params["h"])                     // raw files a client must replace
```

```text
dtf/<TableID>/<frame>/<generation>/<k1>            a 1-key frame's file
dtf/<TableID>/<frame>/<generation>/<k1>/<k2>_<k3>  a 2–3-key frame's file
dtf/versions                                       255 slots × the last rewrite moment, every frame
state item: pk = base pk ‖ 000, sk = "f" + name: gen, sh (shape), w (snapshot, a SUnixTime), lk/lid (lock)
```

- **Declaring:** 1–3 Keys and 1–3 Rows (integer `Col`s; `Key` of each row has
  every Keys and Rows `Col` set), and Sums (integer or float
  `Col`s, floats kept as `round(v × 10⁶)`) or `Count`, every column with a `cb`
  tag in 1..255. The table needs `Updated` and a GSI whose Keys start with it
  (`{Slot: G2, Keys: Cols(t.Updated.Size(32))}`), and no Partition. A negative
  Keys or Rows value fails the write before it lands. `Delete` fails: a record
  leaves the frames with `Status` 0.
- **The logic lives in the dataframe module** (`../dataframe`, explained in
  [`DATAFRAMES.md`](../dataframe/DATAFRAMES.md)): the changelog, the file codec,
  the runs, the rebuilds and the reads. dynamo is its backend: it compiles the
  frames from the schema, writes every item's `crt` and `cgl` (the changelog, a
  Binary attribute beside `d` and `ver`: what the frame fields held before each
  change of the last ~36 h), keeps the state item and the lock, and reads the
  records written since a snapshot through the GSI on `Updated`. A table with
  frames reads the stored version of every write, as for GroupBy, to compute the
  next `cgl`; the write is the one item.
- **Run** (`MaterializeDataFrames`, every 10 minutes): moves the files to now − 2
  minutes, from the records the GSI returns past the snapshot `w`; rebuilds a
  frame not built in its shape or too far behind. A crashed run is finished by
  the next one.
- **Reads:** `Exec` returns the files as the last run left them, 2 to 12 minutes
  behind; `Fresh()` also moves the records written since `w` to their current
  values. Keys[0] takes an Eq or a Between (at most 400 values); the later Keys an
  Eq on a leading run, or nothing: then the folder of each Keys[0] value is
  listed. Before the first run builds the frame, a read fails with
  `ErrFrameNotBuilt`.
- **Raw files for a client** (`ExecChanged(heldGeneration, heldFiles)`): the
  client keeps the files and sends what it holds (`<keys>.<snapshot>[.<slot>],…`);
  the answer is a colbin body (`db.EncodeChangedFiles`) with only the files it
  must replace, as current as `Fresh()`. Stale copies are found through each
  file's slot in `dtf/versions` (DATAFRAMES.md 3.4, 7.1).
- dynamo keeps S3 frames: the program declares `db.SetFrameStorage(db.S3Frames)`
  (genix-orm `db`) at boot, before the first table with DataFrames compiles.
- **Rebuild** (`RebuildDataFrames(name)`, `""` every frame; also `Reprocess(true)`):
  sums what every record held at now − 2 minutes into a new generation, exact
  whatever writes land meanwhile.
- **Drop** (`DropDataFrame(name)`): a frame removed from the schema leaves its
  state item and files behind; this deletes both. It refuses a declared frame.
- **Best-effort, like GroupBy:** two plain Puts racing on one record compute their
  changelog from the same read, an `InsertMany` of a stored record drops its
  changelog, a `ReprocessRecords` writes without moving `Updated`, and Lambdas on
  code without the frame write no changelog: each drifts a frame until
  `RebuildDataFrames`. `Modify`/`PutManyIfVersion` are exact.

## Text search (`textsearch.go`)

An entity can keep a text index in the backend the app installs with
`db.SetTextSearchBackend` (genix-s3 through `search/genixs3`, or the GenixSearch daemon through
`search/daemon`), the same one the Scylla driver uses:

```go
func (t ItemTable) GetSchema() dynamo.Schema {
    return dynamo.Schema{
        Entity:     "item",
        Partition:  dynamo.Cols(t.CompanyID.Size(16)),
        Keys:       dynamo.Cols(t.ID.Size(31)),                // the document ID
        TextSearch: &dynamo.TextSearch{Columns: dynamo.Cols(t.Name, t.Brand)},
    }
}

hits, err := Items.SearchTextIDs("polo rojo", 20, 0, companyID)   // []db.TextHit, best first
hits, err = Items.SearchText(&out, "polo rojo", 20, 0, companyID) // also reads the records (GetMany)
```

- One index per (entity, partition), named after the Partition values like Scylla does: `p12`
  for one column, `p3_p12` for two, `all` for an entity without Partition.
- `Keys` must be a single integer column that fits int32: it is the document ID.
- The text is the `Columns` joined by a space; only active records are indexed (`Status` != 0).
- An entity with TextSearch reads the stored version of what it writes, like one with GroupBy, so
  every write (`Put`, `PutMany`, `InsertMany`, `PutIfAbsent`, `Modify`, `PutManyIfVersion`,
  `Delete`) sends the index only what changed: the text, or the active state. `DeleteRecordsAll`
  drops the index of every partition it emptied. A write fails before it lands when no backend is
  installed. `Manual: true` turns the sync off.
- `ReprocessRecords` and `CopyRecordsFrom` write silently: reindex after them.
- Maintenance: `ReindexTextSearch(partitionValues...)`, `ReindexTextSearchAll()`,
  `CompactTextSearch(...)` and `DropTextSearch(...)`, also on the `Controller` interface.

## Optimistic concurrency: `PutManyIfVersion`, `Modify` (`modify.go`)

A write replaces the whole record (it is one blob), so two read-modify-writes of
the same record lose one of them. These two don't:

```go
// batch: read consistently, edit, write only what nobody wrote in between
accounts, err := Accounts.GetMany([]Account{{ID: 7}, {ID: 8}})  // consistent BatchGetItem
for i := range accounts { accounts[i].Balance += 100 }
lost, err := Accounts.PutManyIfVersion(accounts) // re-read, re-edit and retry these
```

- **PutManyIfVersion** writes each record with a conditional PutItem: the item's
  `ver` must still equal the record's `Version` (0: no item may exist), and the
  record is written at the next version. Everything else is PutMany's:
  hidden rows diffed against the stored versions (one consistent BatchGetItem)
  and batched, the by-IDs slots raised once. Only the base items are single
  PutItems (BatchWriteItem takes no condition), run 10 at a time. It returns the
  records that lost a race, unwritten; the caller re-reads, re-edits and retries
  them (`ConflictBackoff(attempt)` is the pause Modify uses).
- **GetMany** is the read before it: a consistent BatchGetItem (100 keys per
  call), missing keys left out, any order. Each item is billed rounded up to 4 KB.
- **GetManyForUpdate** is GetMany that also keeps the stored blobs in the
  process **write cache** (`write_cache.go`), so the PutManyIfVersion that
  follows diffs the hidden rows without its own stored-version read. `Modify`
  keeps its read there too. An entry (pk#sk → `ver`, blob) is used only at the
  exact version the write is conditioned on, which the condition then proves; a
  record expected new (version 0) needs no read at all. Entries live 15 s, up to
  10,000; a full cache drops expired ones, else stops taking new ones. Only
  tables with hidden rows are cached, and plain Put/PutMany never use it (with no
  condition, a stale entry would diff wrong rows).

For one record, `Modify` runs the whole loop:

```go
saved, err := Accounts.Modify(Account{ID: 7}, func(account *Account, exists bool) error {
    account.Balance += 100 // edit the record as stored right now
    return nil
})
```

- **Every table is versioned:** the item attribute `ver` is the one value
  DynamoDB compares (`#ver = :ver`). An item stored before Version existed has
  no `ver`: `Modify` returns an error naming it until the data is migrated.
- **Modify** reads the item consistently, runs the change, and writes it with
  `PutManyIfVersion`, conditioned on the version it read whatever the change did
  to `Version`. If another write landed in between, it reads and runs the
  change again: up to 8 attempts with a growing pause (about 2s in all), then
  `ErrWriteConflict`. **The change must be safe to run more than once.**
- `exists` is false when nothing is stored: the change gets the bare key and may
  create the record. A change that leaves the record byte-identical writes
  nothing and moves no version. The change must not edit the Keys.
- A lost race is still billed. A stored item with no `ver` fails with an error
  naming it, instead of losing every attempt.
- **Rows of a lost write:** the new hidden rows go before the conditional put.
  On a lost race they stay as extra rows (fan-out and delta rows alike), which
  reads re-check against the record.
  **FullCopy caveat:** a lost write may have rewritten a FullCopy row with its
  own, never-stored record, and a Contains returns that copy until the next
  successful write of the record. Modify always ends in one; a PutManyIfVersion
  caller that drops a lost record instead of retrying it leaves the stale copy.
- **Derived data:** a record computed from other records is read first, then
  its inputs (with `Consistent()`), and every writer of those inputs recomputes
  the derived record after its own write. The write that lands last was then
  computed from the newest inputs. In a batch, read all the derived records,
  then the inputs once for all of them.
- `Query().Consistent()` reads the base table with strong consistency (2× the
  read units), the BatchGetItem of a keys-only Contains included. A query planned
  on a GSI fails: GSIs can't read consistently.

## Using it

```go
var Products = dynamo.NewRepo[ProductTable, Product]()   // compile once, reuse

// writes
Products.Put(&p)
Products.PutMany(list)          // batched (25/req) with unprocessed-item retry
Products.InsertMany(list)       // PutMany for records known to be new: no stored-version read
err := Orders.AssignIDs(orders) // reserve the autoincrement IDs now, write later with InsertMany
written, err := Products.PutIfAbsent(&p) // false when the key already exists: one conditional PutItem
saved, err := Products.Modify(Product{ID: "sku1"}, change) // read-modify-write, retried on a race
lost, err := Products.PutManyIfVersion(read)               // batch: write unless written since the read
Products.Delete(&Product{ID: "sku1"})

// point read (only the Partition and Keys fields needed)
got, err := Products.Get(Product{ID: "sku1"})

// top N of one partition (one value per Partition column, in schema order;
// none for an entity without Partition)
top, err := Products.TopN(10)

// list an entity regardless of partition (a Query when the entity has no
// Partition, else a Scan over its pk range; admin/debug)
all, err := Products.Scan(10)

// queries — Products.T carries the named, typed columns
var out []Product
err := Products.Query().
    Between(Products.T.ID, "sku1", "sku5").            // -> sk range (order-preserving)
    Desc().Limit(50).
    Exec(&out)

// query a GSI: an Eq prefix and one range on its Keys, then on the base Keys
Products.Query().Eq(Products.T.CategoryID, int32(7)).Exec(&out)                                    // gsi-1
Products.Query().Eq(Products.T.CategoryID, int32(7)).Between(Products.T.Price, 100, 900).Exec(&out) // gsi-1
Products.Query().Eq(Products.T.Brand, "acme").BeginsWith(Products.T.ID, "sku").Exec(&out)           // gsi-2

// query a fan-out index: records whose TagIDs hold 3 or 9
Products.Query().Contains(Products.T.TagIDs, 3, 9).Exec(&out)

// filter a non-key field (Price is in no key): only QueryScan() allows it,
// and it reads at most 5 MB
Products.QueryScan().Eq(Products.T.Brand, "acme").Gt(Products.T.Price, int64(1000)).Exec(&out)
```

### `Query()` vs `QueryScan()`

`Query()` is strict: every predicate must be served by a key (pk, sk or a GSI
key). A predicate on a field that lives only inside `d` fails at plan time with
`Query() cannot filter <field> through an index: use QueryScan()`. `QueryScan()`
plans the same index read, then filters the decoded records in memory — so it
pays for every row the index returns, matched or not. To keep that bounded it
stops with an error once it has read more than **5 MB** (640 RCU, eventually
consistent: 4 KB per 0.5 RCU) without finishing. The budget is counted in read
units, not pages, because a keys-only `Contains` also spends BatchGetItem reads
that are not Query pages. The error wraps `ErrQueryScanBudget`, and the records
matched until then are kept (`Exec` already appended them; `QueryScanRecords`
returns them with the error), so a caller may use them as a partial result. Predicate order never matters: the planner picks the
index, not the call order.

### How a query is planned (`query.go`)

1. **Access path** — a `Contains` (or `Delta`) targets its fan-out rows (and
   needs `=` on every `Partition` column). Otherwise every path is a hash and a
   sorted range: the base table (`pk` + `sk` over the `Keys`), each GSI (`hN`
   + `rN` over its Keys, then the base Keys) and each local index (its rows' `sk`
   over its Keys, then the base Keys). A path is usable when each of its
   partition columns has an `=`; the usable one whose key condition serves the
   most predicates wins, and a tie goes to the base table, then to the GSIs in
   declared order, then to the local indexes.
2. **Range condition** — an `=` on a leading run of the range columns, then one
   `=`, `begins_with`, range or `between`. On fan-out rows the sort columns are
   the index `Keys` (the element pins the slice like an `=`) followed by the
   `Keys`. What the key condition can't express exactly (a strict `<` under an
   equality prefix) is kept as a key filter, checked in memory — still a key
   predicate, so `Query()` allows it.
3. **Leftovers** — predicates on non-key fields (which live inside `d`) are
   rejected by `Query()` and evaluated **in memory** by `QueryScan()`.

> Every range key (`sk`, `rN`, a fan-out row's sk) is a composite built the same
> way, so the range rules are uniform. Every range is exact at any position of a
> composite sort key: the rows whose ranged column equals `v` sort in `[v, v·01)`
> (`01` is the byte after the `00` separator), so `<= v` is `< v·01`, `> v` is
> `>= v·01` and `BETWEEN a AND b` is `BETWEEN a AND b·01`. After an equality prefix a
> one-sided range becomes a `BETWEEN` bounded by that prefix (else it would run
> into the next prefix value's rows); only a strict `<` there also needs the
> in-memory filter.

## Live check (`ormcheck/`)

`ormcheck.Run` writes one record into each of two check tables (`ormcheck_order`:
partitioned, packed sort key, sorted GSIs (one with its own partition), keys-only array
indexes; `ormcheck_product`: no partition, FullCopy array index, a keyless and a
ColSlice delta index), reads them back
through every access path, updates them and reads again, then wipes them. Each
line shows the result, and the calls and capacity (RCU/WCU) the ORM spent. In
berryapps it is action 4 of the deploy tool (`./app.sh deploy`), against the real
table. Importing the package installs its capacity meter through `dynamo.ClientOptions`.

## Introspection: schema as data (`introspect.go`)

`dynamo.GetSchema[Table]()` returns a JSON-serializable `TableSchema` — an optional
label, the Go struct name (via reflection), the entity namespace, the physical
table, the base-table primary key, and every GSI with its key columns and type.
It's the backend half of a frontend table visualizer: expose it from an endpoint
and render it.

Give a schema a human label with the optional `Name` field on `GetSchema()`:

```go
func (t ProductTable) GetSchema() dynamo.Schema {
    return dynamo.Schema{
        Name:   "Products",   // optional, informational only
        Entity: "prod",
        // ...
    }
}

schema := dynamo.GetSchema[models.ProductTable]()   // or Products.Schema()
json.NewEncoder(w).Encode(schema)
```

```jsonc
{
  "name": "Products",           // Schema.Name (may be "")
  "struct": "ProductTable",     // Go table struct name (reflection)
  "entity": "prod",
  "tableID": 12345678,          // Schema.TableID, or HashTableID(Entity)
  "tableName": "demo-app",      // physical DynamoDB table
  "partition": null,            // no Partition: pk = TableID
  "keys": [
    { "field": "ID", "attr": "ID", "type": "string" }
  ],
  "indexes": [
    { "kind": "primary", "hashAttr": "pk", "rangeAttr": "sk", "partition": [], "rangeColumns": [ /* ID */ ] },
    { "kind": "array", "hashAttr": "pk", "rangeAttr": "sk", "partition": [], "rangeColumns": [ /* TagIDs, ID */ ] },
    { "kind": "gsi", "name": "gsi-1", "hashAttr": "h1", "rangeAttr": "r1", "partition": [], "rangeColumns": [ /* CategoryID, Price, ID */ ] },
    { "kind": "gsi", "name": "gsi-2", "hashAttr": "h2", "rangeAttr": "r2", "partition": [], "rangeColumns": [ /* Brand, ID */ ] }
  ],
  "fields": [                   // every table struct column, in declaration order
    { "field": "ID", "attr": "ID", "type": "string" },
    { "field": "Name", "attr": "Name", "type": "string" }
  ]
}
```

Each access path lists its hash columns (`partition`, an equality each) and its
range columns (`rangeColumns`, in order). It's a cold path that reads the table
struct's `GetSchema()` directly — no accessors, no `metaCache` — so it needs only
the table type, not the record type.

## Controllers: uniform entity operations (`controller.go`)

Following genix's `ScyllaController` / `ScyllaControllerInterface`, the ORM
exposes a non-generic `Controller` handle so a heterogeneous set of entities can
be driven by one command. `*Repo[T,E]` implements it, so the same value used for
reads/writes is its controller; `dynamo.NewController[T,E]()` builds one directly.

```go
type Controller interface {
    Entity() string             // entity name (keys are namespaced by its TableID)
    TableName() string          // physical DynamoDB table
    Schema() TableSchema        // serializable schema (see introspection)
    DeleteRecordsAll() (int, error)
    // Strict, index-only dynamic query by field name; newest first when desc.
    QueryRecords(preds []QueryPredicate, limit int32, desc bool) ([]any, error)
    // The same, filtering what no key serves in memory (QueryScan, 5 MB cap).
    QueryScanRecords(preds []QueryPredicate, limit int32, desc bool) ([]any, error)
    // JSON array → E values, every key built: a bad payload fails before a write.
    DecodeRecords(recordsJSON []byte) ([]any, error)
    // PutMany of E values; returns them as written (autoincrement IDs assigned).
    PutRecords(records []any) ([]any, error)
    // Rebuild the hidden rows, counters and by-IDs slots from the records (dry run unless write).
    Reprocess(write bool) (DerivedReport, error)
    // Run a transform over every record, writing back the changed ones silently (dry run unless write).
    ReprocessRecordsAny(transform func(record any) (bool, error), write bool) (RecordsReport, error)
    // Re-encode in the current colbin every "d" blob the previous one wrote (dry run unless write).
    ReprocessBlobs(decodeLegacy func(data []byte, dst any) error, write bool) (ReprocessReport, error)
}

// Registry — the analogue of genix's MakeScyllaControllers().
controllers := []dynamo.Controller{ models.Products, models.Orders }
for _, c := range controllers {
    n, err := c.DeleteRecordsAll()   // wipe every record of the entity
    fmt.Printf("%s: %d deleted (%v)\n", c.Entity(), n, err)
}
```

`DeleteRecordsAll` scans the entity's two pk ranges — base rows
(`TableID ‖ 0…0` to `TableID ‖ 9…9`) and array index rows (3 digits longer) —
projecting only the key attributes, then deletes in
`BatchWriteItem` batches of 25 with the same unprocessed-item retry as `PutMany`.
The returned count includes array index rows and GroupBy counters.
A table with a delta index first reads its records whole, and after the delete
logs each one as deleted: the clients' caches drop them on their next sync.
The by-IDs slot files (S3) stay: a recreated record raises its slot to a later
tick. Sibling entities and the internal
sequence counters (pk 0) are outside those ranges and untouched.
**Destructive, no undo.** Exposed on the CLI as `go run . wipe`.

`ReprocessBlobs` carries the stored data across a colbin release that changes the
wire. It scans the same two pk ranges, and every `d` there (base rows, full-copy
array index rows, GroupBy counter keys) is a colbin of `E`: it decodes it with
`decodeLegacy` (the caller vendors the old colbin, since Go holds one version of a
module), re-encodes it with the current one, checks the result decodes back to
the same record, and `UpdateItem`s only `d`, conditional on the blob read. `ver`,
keys, counters and the change log are untouched, so no delta client refetches. A blob the current
colbin already round-trips is left alone, so a second run rewrites nothing.

## Reprocessing: change the stored data at will (`reprocess_records.go`, `reprocess_derived.go`)

The records are the truth; everything else is derived from them. Two passes fix
either side, both idempotent, both with a dry run (`write` false):

```go
// 1. Change records: the transform edits each one in place and says whether it changed it.
report, err := Stories.ReprocessRecords(func(story *Story) (bool, error) {
    if story.Points >= 0 {
        return false, nil // untouched: no write, costs only the read
    }
    story.Points = 0
    return true, nil
}, true)

// 2. Rebuild what derives from them: hidden rows, GroupBy counters, by-IDs slots.
derived, err := Stories.Reprocess(true)
```

- **`ReprocessRecords` writes silently.** A changed record is one conditional
  `PutItem` of its base item (`d` still the blob read), with `Updated` and `Version`
  as the record holds them: no stamp, no log append, so a migration keeps the real
  last-write times and no client refetches. A concurrent write wins and is reported.
- **It moves keys.** A record whose key changed, or that is stored under a key the
  schema no longer builds (Keys or a `Size` changed, an autoincrement ID still 0),
  is written at its new key, only if that key is free, and its old item is deleted.
- **It can only see what the current struct decodes.** A field changing type keeps
  its old value on its old `cb` id under a new name until a transform carries it
  over; the new field takes a `cb` id no field ever used, since old blobs may still
  hold a removed field's.
- **`Reprocess` writes only what differs.** It reads every record and every hidden
  row (`base pk ‖ 3 digits`), puts the missing rows and FullCopy rows behind their
  record, deletes the rows no record produces (a removed element, an index no
  longer declared or reshaped), recomputes the counters of every partition and
  raises the slots of the records written this year cycle. A table with nothing to
  fix costs reads only. Writes landing while it runs can be undone by it: run it
  when the table is quiet.
- **Cost.** An entity without partition columns is one `Query`; any other is a
  table `Scan` filtered to its pk ranges, billed for the whole shared table.
- Run `ReprocessRecords` first, then `Reprocess`: the silent writes leave the
  derived data behind.

## Performance: cached metadata + precompiled accessors

Like genix, the ORM separates immutable metadata from per-query state:

- **Table metadata is compiled once and cached** (`metaCache`, keyed by record
  type): schema validation, key/index resolution and the accessor table are
  built a single time.
- **Field reads on the hot paths use precompiled `xunsafe` accessors**, not
  runtime reflection. During compilation each record field gets a
  type-specialized closure (`getStr`/`getI64`/`getU64`/`getF64`/`getBool`, built
  off `xunsafe.NewField`); building `pk`/`sk`/index slots and evaluating
  post-filters reads straight from the struct pointer (`unsafe.Pointer`) with the
  width-correct getter — no `reflect.Value.Field` per row.
- The **whole-record encode/decode** into column `d` goes through `colbin`,
  which is itself `xunsafe`-based.

So the only reflection left is one-time, at compile: after that, both the key
path and the record body avoid it.

## What was intentionally dropped from genix

Materialized/hash/radix views, `int64` packing, index groups, the generic-record
by-IDs reads, and CQL deploy/homologation. DynamoDB's fixed physical schema and string
keys make most of that unnecessary — so this is, as expected, a much smaller
ORM. (Cached metadata, precompiled `xunsafe` accessors, autoincrement sequences,
by-IDs slots and entity controllers are kept/ported — see above.)

## Config & tests

- Table name from `dynamo.TableName` (set at startup); falls back to the
  `DYNAMO_TABLE` environment variable, then `demo-app`.
- `dynamo.SetFileStore(store)` once at startup, before the first write: the `utils.FileStore`
  where the by-IDs slot files, the delta logs and the DataFrames live
  (`utils.NewMemoryFileStore()` for tests).
- Client uses the standard AWS chain; set `DYNAMO_ENDPOINT` for a local DynamoDB.
  `ClientOptions` customize the client before its first call: an `HTTPClient`
  whose transport tunnels each request elsewhere (through a proxy that signs it)
  plus placeholder `Credentials` leave every operation of the ORM unchanged.
- `go test ./dynamo/` runs fully offline (encoding, marshaling and query
  planning); it does not require AWS. Set `GENIX_ORM_DYNAMO_TEST` to a DynamoDB Local endpoint
  (`podman run -d -p 127.0.0.1:18077:8000 amazon/dynamodb-local -jar DynamoDBLocal.jar -inMemory`)
  to also run the text search writes against a real table.

## Quick listing from the CLI

```sh
cd backend
go run . seed       # insert demo products and orders
go run . fn1        # prints the top 10 records of each sample table
go run . wipe       # delete ALL records of every entity (via controllers)
```

`fn1` needs live DynamoDB access (standard AWS env, or `DYNAMO_ENDPOINT` for a
local DynamoDB). It calls `Products.Scan(10)` / `Orders.Scan(10)` and prints
each decoded record; connection/permission errors are reported per table.
```
