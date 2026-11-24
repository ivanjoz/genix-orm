package mariadbdriver

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unsafe"

	"github.com/ivanjoz/genix-orm/dataframe"
	"github.com/ivanjoz/genix-orm/db"
	"github.com/ivanjoz/genix-orm/utils"
)

// DataFrames as SQL aggregate tables (dataframe/aggregate_table.go). Each frame of a table is one table
// `<table>__agg_<frame>`:
//
//	partition_id INTEGER, packed_key BIGINT, one INT/BIGINT per summed column (7 with a week spread)
//	PRIMARY KEY (partition_id, packed_key)
//
// and its file marks `<table>__agg_<frame>__files` (dataframe/file_marks.go), the moment each file
// last changed:
//
//	partition_id INTEGER (the table partition), part BIGINT, file_key BIGINT, updated INTEGER
//	PRIMARY KEY (partition_id, part, file_key)
//
// A frame with UseFileCache, stored or derived (dataframe/derived.go), also has its file cache
// `<table>__agg_<frame>__files_cache`: per file, the file as a ReadChanged last encoded it and the
// `updated` of the mark it was built at. A derived frame has no aggregate table nor marks: it reads
// its source's.
//
// The write path keeps both exact in the record's transaction (writeFrameAggregates): the lines the
// stored record gave go out, the lines the written one gives come in, one upsert per touched row in
// packed-key order, a row whose sums net to zero deleted, and the touched files marked. ReadChanged
// reads the marks of its range first and the aggregate rows of the files to send only
// (readFrameChanged). Deploy rebuilds a table whose frame changed shape (deployFrameAggregates), from
// the records, and records the shape in `_frame_shapes`. pgdriver keeps an `updated` per aggregate row
// instead of file marks.

// dataFrameInfo is a table's compiled DataFrames.
type dataFrameInfo struct {
	frames     *dataframe.Table
	recordType reflect.Type
	// storedColumns are every persisted column with a field: a ToFrames method may read any of them,
	// so a write reads whole stored records.
	storedColumns []db.IColInfo
	// hasToFrames: a frame is declared by a ToFrames method, which may read any column (an expanded
	// slice too), so an increment must go through the stored record (expanded_slices.go). A frame
	// declared by columns names scalars only.
	hasToFrames bool
	// aggregateTables are the frames' aggregate tables, by frame index.
	aggregateTables []tableSpec
	// fileMarkTables are the frames' file marks tables, by frame index.
	fileMarkTables []tableSpec
	// fileCacheTables are the file caches of the frames with UseFileCache, stored or derived, by frame
	// name, in declaration order.
	fileCacheTables map[string]tableSpec
}

// storedFrameOf is the stored frame whose aggregate table and marks a frame reads: a derived frame's
// source, the frame itself otherwise.
func storedFrameOf(frame *dataframe.Frame) *dataframe.Frame {
	if frame.Source != nil {
		return frame.Source
	}
	return frame
}

// configureDataFrames validates a table's DataFrames and compiles them. Schema mistakes panic when
// the table compiles.
func configureDataFrames(table *MariaTable, schema db.TableSchema, schemaStruct reflect.Value) {
	if len(schema.DataFrames) == 0 {
		return
	}
	fail := func(format string, args ...any) {
		panic(fmt.Sprintf(`Table "%v": DataFrames `, table.Name) + fmt.Sprintf(format, args...))
	}
	partitionColumn := table.GetPartKey()
	if partitionColumn == nil || partitionColumn.IsNil() {
		fail("require a partition column: the aggregate rows are kept per partition")
	}
	if fieldType := partitionColumn.GetType().FieldType; fieldType != "int32" && fieldType != "int" {
		fail(`partition column "%v" must be int32. Found: %v`, partitionColumn.GetName(), fieldType)
	}
	recordTyped, isTyped := schemaStruct.Addr().Interface().(interface{ BaseStructType() reflect.Type })
	if !isTyped || recordTyped.BaseStructType() == nil {
		fail("need the table's record type")
	}

	var statusColumn db.IColInfo
	if column := table.ColumnsMap["status"]; column != nil && !column.IsNil() {
		if !isIntegerFieldType(column.GetType().FieldType) {
			fail(`status column must be an integer. Found: %v`, column.GetType().FieldType)
		}
		statusColumn = column
	}
	specs := make([]dataframe.Spec, len(schema.DataFrames))
	for specIndex, declared := range schema.DataFrames {
		declared, err := declared.ResolveShared(table.Name)
		if err != nil {
			fail("%v", err)
		}
		specs[specIndex] = dataframe.Spec{Name: declared.Name, Count: declared.Count, Version: declared.Version,
			UseZeroSumsMask: declared.UseZeroSumsMask, Projection: declared.ToFrames,
			UseInt64Part: declared.UseInt64Part, UseWeekSpread: declared.UseWeekSpread, UseFileCache: declared.UseFileCache,
			DerivedFrom: declared.DerivedFrom, Derivation: declared.Derive, Shared: declared.SharedSpec()}
		// A derived frame takes its columns from its Derive struct and its source.
		if declared.ToFrames != nil || declared.DerivedFrom != "" || declared.Derive != nil {
			continue
		}
		var lineColumns []db.IColInfo
		frameColumnOf := func(declaredColumn db.Coln) dataframe.Column {
			column := table.ColumnsMap[declaredColumn.GetName()]
			if column == nil || column.GetInfo().IsVirtual {
				fail(`frame %q column "%v" must be a persisted column of the table`, declared.Name, declaredColumn.GetName())
			}
			fieldType := column.GetType().FieldType
			isFloat := fieldType == "float32" || fieldType == "float64"
			if !isFloat && !isIntegerFieldType(fieldType) {
				fail(`frame %q column "%v" must be an integer or a float. Found: %v`, declared.Name, column.GetName(), fieldType)
			}
			lineColumns = append(lineColumns, column)
			// The column's position names it in the frames' shape; its integer type sizes its packed-key width.
			fieldKind := column.GetInfo().Field.Type.Kind()
			return dataframe.Column{FieldName: column.GetName(), ColumnID: int(column.GetInfo().Idx), IsFloat: isFloat,
				Bits: dataframe.IntegerKindBits(fieldKind), Kind: fieldKind}
		}
		for _, column := range declared.Keys {
			specs[specIndex].Keys = append(specs[specIndex].Keys, frameColumnOf(column))
		}
		for _, column := range declared.Rows {
			specs[specIndex].Rows = append(specs[specIndex].Rows, frameColumnOf(column))
		}
		for _, column := range declared.Sums {
			specs[specIndex].Sums = append(specs[specIndex].Sums, frameColumnOf(column))
		}
		// The Part goes last in the line, after the Sums.
		if declared.Part != nil {
			partColumn := frameColumnOf(declared.Part)
			specs[specIndex].Part = &partColumn
		}
		specs[specIndex].LinesOf = columnLinesOf(lineColumns, statusColumn)
	}
	if err := db.CheckFrameStorage(table.Name, "mariadbdriver", db.TableFrames); err != nil {
		fail("%v", err)
	}
	frames, err := dataframe.Compile(table.Name, uint64(table.ID), specs)
	if err != nil {
		fail("%v", err)
	}
	info := &dataFrameInfo{frames: frames, recordType: recordTyped.BaseStructType(), fileCacheTables: map[string]tableSpec{},
		hasToFrames: slices.ContainsFunc(schema.DataFrames, func(declared db.DataFrame) bool { return declared.ToFrames != nil })}
	for frameIndex := range frames.Frames {
		frame := &frames.Frames[frameIndex]
		if err := frame.CheckPackedKey(table.Name); err != nil {
			fail("%v", err)
		}
		info.aggregateTables = append(info.aggregateTables, aggregateTableSpec(table.Namespace, table.Name, frame))
		info.fileMarkTables = append(info.fileMarkTables, fileMarksTableSpec(table.Namespace, table.Name, frame))
	}
	for _, frame := range info.cachedFrames() {
		info.fileCacheTables[frame.Name] = fileCacheTableSpec(table.Namespace, table.Name, frame)
	}
	for _, column := range table.ColumnsMap {
		if !column.GetInfo().IsVirtual && column.GetInfo().Field != nil {
			info.storedColumns = append(info.storedColumns, column)
		}
	}
	slices.SortFunc(info.storedColumns, func(left, right db.IColInfo) int { return int(left.GetInfo().Idx) - int(right.GetInfo().Idx) })
	table.dataFrames = info
}

func isIntegerFieldType(fieldType string) bool {
	return slices.Contains([]string{"int8", "int16", "int32", "int64", "int"}, fieldType)
}

// columnLinesOf is the LinesOf of a frame declared by columns: one line of the columns' values, none
// when status is 0.
func columnLinesOf(lineColumns []db.IColInfo, statusColumn db.IColInfo) func(record unsafe.Pointer) ([]dataframe.Line, error) {
	return func(record unsafe.Pointer) ([]dataframe.Line, error) {
		if statusColumn != nil && db.ConvertToInt64(statusColumn.GetRawValue(record)) == 0 {
			return nil, nil
		}
		line := make(dataframe.Line, len(lineColumns))
		for position, column := range lineColumns {
			var err error
			if line[position], err = frameValueOf(column, column.GetRawValue(record)); err != nil {
				return nil, err
			}
		}
		return []dataframe.Line{line}, nil
	}
}

// frameValueOf is a column's value as frames keep it: integers as they are, floats ×
// dataframe.FloatScale, null as 0.
func frameValueOf(column db.IColInfo, rawValue any) (int64, error) {
	if plainValue, isNamed := db.NormalizeNamedNumeric(rawValue); isNamed {
		rawValue = plainValue
	}
	floatValue, isFloat := 0.0, false
	switch value := rawValue.(type) {
	case nil:
		return 0, nil
	case float32:
		floatValue, isFloat = float64(value), true
	case float64:
		floatValue, isFloat = value, true
	}
	if !isFloat {
		return db.ConvertToInt64(rawValue), nil
	}
	scaled, isKept := dataframe.ScaledFloat(floatValue)
	if !isKept {
		return 0, fmt.Errorf(`DataFrame column "%v" holds %v, outside what a frame keeps (±1.1e12, 6 decimals)`, column.GetName(), floatValue)
	}
	return scaled, nil
}

// cloneRecord is a new record holding a copy of source; nil source: a zero record.
func (info *dataFrameInfo) cloneRecord(source unsafe.Pointer) unsafe.Pointer {
	record := reflect.New(info.recordType)
	if source != nil {
		record.Elem().Set(reflect.NewAt(info.recordType, source).Elem())
	}
	return record.UnsafePointer()
}

/* The aggregate tables */

// aggregateTableSpec is a frame's aggregate table: a column per summed value, named after its frame
// struct field (record_count for the count), INT for an int32 field and BIGINT otherwise. partition_id
// is a BIGINT with UseInt64Part. The 7 day columns of a week spread are nullable: a day nothing moved
// on stays NULL, which costs a bit of the row's null bitmap and no bytes. No moment: the file marks
// keep it per file.
func aggregateTableSpec(database, tableName string, frame *dataframe.Frame) tableSpec {
	partitionType := "INT"
	if frame.UsesInt64Part {
		partitionType = "BIGINT"
	}
	columns := []columnSpec{{"partition_id", partitionType, true}, {"packed_key", "BIGINT", true}}
	for storedPosition, sumColumnName := range aggregateSumColumns(frame) {
		sumType := "BIGINT"
		if frame.StoredSumIsInt32(storedPosition) {
			sumType = "INT"
		}
		columns = append(columns, columnSpec{sumColumnName, sumType, !frame.UsesWeekSpread})
	}
	return tableSpec{database: database, name: frameTableBase(tableName, frame),
		columns: columns, primaryKey: []string{"partition_id", "packed_key"}}
}

// sharedFrameTablePrefix starts the tables of a shared frame, which belong to no table.
const sharedFrameTablePrefix = "__frame_"

// frameTableBase is the name a frame's tables start with: `<table>__agg_<frame>`, or
// `__frame_<frame>` for a frame several tables write (dataframe/shared.go).
func frameTableBase(tableName string, frame *dataframe.Frame) string {
	frameName := strings.ReplaceAll(frame.Name, "-", "_")
	if frame.Shared != nil {
		return boundedIdentifier(sharedFrameTablePrefix + frameName)
	}
	return boundedIdentifier(tableName + "__agg_" + frameName)
}

// fileMarksTableSpec is a frame's file marks table: per table partition, Part value (0 without a Part)
// and file key (the packed Keys, 0 without Keys), the SUnixTime the file last changed. Its layout
// never depends on the frame, so deploy homologates it as any side table.
func fileMarksTableSpec(database, tableName string, frame *dataframe.Frame) tableSpec {
	return tableSpec{database: database, name: boundedIdentifier(frameTableBase(tableName, frame) + "__files"),
		columns:    []columnSpec{{"partition_id", "INT", true}, {"part", "BIGINT", true}, {"file_key", "BIGINT", true}, {"updated", "INT", true}},
		primaryKey: []string{"partition_id", "part", "file_key"}}
}

// fileCacheTableSpec is the file cache of a frame with UseFileCache: per file of its marks (a derived
// frame's are its source's), `data` the file as a ReadChanged last encoded it (empty: no rows) and
// `built_updated` the mark's `updated` it was built at; the cache is current while they are equal.
// Apart from the marks, so a write marking a file never touches the cache rows, and a derived frame
// caches its own files over its source's marks. InnoDB, as every table: MariaDB cannot drop the redo
// log of one table.
func fileCacheTableSpec(database, tableName string, frame *dataframe.Frame) tableSpec {
	return tableSpec{database: database, name: boundedIdentifier(frameTableBase(tableName, frame) + "__files_cache"),
		columns: []columnSpec{{"partition_id", "INT", true}, {"part", "BIGINT", true}, {"file_key", "BIGINT", true},
			{"built_updated", "INT", true}, {"data", "LONGBLOB", true}},
		primaryKey: []string{"partition_id", "part", "file_key"}}
}

// cachedFrames are the frames with UseFileCache, stored then derived, in declaration order.
func (info *dataFrameInfo) cachedFrames() []*dataframe.Frame {
	cached := []*dataframe.Frame{}
	for _, frames := range [][]dataframe.Frame{info.frames.Frames, info.frames.DerivedFrames} {
		for frameIndex := range frames {
			if frames[frameIndex].UsesFileCache {
				cached = append(cached, &frames[frameIndex])
			}
		}
	}
	return cached
}

// aggregateSumColumns names the summed columns of a frame's aggregate table, in its stored sums' order:
// with a week spread each one 7 times, <name>_1 (Monday) … <name>_7 (Sunday).
func aggregateSumColumns(frame *dataframe.Frame) []string {
	baseNames := make([]string, 0, frame.SumsCount)
	for _, sumColumn := range frame.Sums {
		baseNames = append(baseNames, db.ToSnakeCase(sumColumn.FieldName))
	}
	if frame.CountsRecords {
		baseNames = append(baseNames, "record_count")
	}
	if !frame.UsesWeekSpread {
		return baseNames
	}
	names := make([]string, 0, frame.StoredSumsCount())
	for _, baseName := range baseNames {
		for day := 1; day <= dataframe.WeekSpreadDays; day++ {
			names = append(names, fmt.Sprintf("%s_%d", baseName, day))
		}
	}
	return names
}

// aggregateTableShape is the layout deploy records for an aggregate table: the frame's AggregateShape,
// marked by the file marks layout (no `updated` column, emptied rows deleted), so a table built with
// pgdriver's layout is rebuilt and its marks written.
func aggregateTableShape(frame *dataframe.Frame) string {
	return frame.AggregateShape() + "-file-marks"
}

// writeFrameAggregates moves the aggregate rows a chunk changes, in its transaction: for every record,
// the lines its stored version gave go out and the lines it gives once written come in. The written
// record is the stored one with the written columns over it, so a partial update still yields its
// whole lines. A record written twice in the chunk counts its last write only, as its row does.
func (table *MariaTable) writeFrameAggregates(transaction *writeTransaction, phase writePhase, chunkStart, chunkEnd int, storedByKey map[string]unsafe.Pointer) error {
	info := table.dataFrames
	lastIndexByKey := map[string]int{}
	recordIndexes := []int{}
	for recordIndex := chunkStart; recordIndex < chunkEnd; recordIndex++ {
		keyToken := table.primaryKeyToken(phase.records.At(recordIndex))
		if position, isSeen := lastIndexByKey[keyToken]; isSeen {
			recordIndexes[position] = recordIndex
			continue
		}
		lastIndexByKey[keyToken] = len(recordIndexes)
		recordIndexes = append(recordIndexes, recordIndex)
	}
	// deltas[frame][partition_id][packed key] are the sums each touched row moves by.
	deltas := make([]map[int64]map[int64][]int64, len(info.frames.Frames))
	for frameIndex := range deltas {
		deltas[frameIndex] = map[int64]map[int64][]int64{}
	}
	for _, recordIndex := range recordIndexes {
		recordPointer := phase.records.At(recordIndex)
		partition := db.ConvertToInt64(table.GetPartKey().GetRawValue(recordPointer))
		storedRecord, isStored := storedByKey[table.primaryKeyToken(recordPointer)]
		writtenRecord := info.cloneRecord(storedRecord)
		for _, stored := range phase.writtenColumns {
			copyColumnValue(stored.column, writtenRecord, recordPointer)
		}
		// LinesOf also refuses what a frame can't keep, before anything commits.
		writtenLines, err := info.frames.LinesOf(writtenRecord)
		if err != nil {
			return fmt.Errorf("table %q: %w", table.Name, err)
		}
		var storedLines dataframe.RecordLines
		if isStored {
			if storedLines, err = info.frames.LinesOf(storedRecord); err != nil {
				return fmt.Errorf("table %q: %w", table.Name, err)
			}
		}
		for frameIndex := range info.frames.Frames {
			frame := &info.frames.Frames[frameIndex]
			if isStored {
				if err := frame.AddLines(deltas[frameIndex], partition, storedLines[frameIndex], -1); err != nil {
					return fmt.Errorf("table %q: %w", table.Name, err)
				}
			}
			if err := frame.AddLines(deltas[frameIndex], partition, writtenLines[frameIndex], 1); err != nil {
				return fmt.Errorf("table %q: %w", table.Name, err)
			}
		}
	}
	updated := db.ManagedUnixTime()
	for frameIndex := range info.frames.Frames {
		if err := table.upsertAggregateRows(transaction, frameIndex, deltas[frameIndex]); err != nil {
			return err
		}
		if err := table.deleteEmptiedAggregateRows(transaction, frameIndex, deltas[frameIndex]); err != nil {
			return err
		}
		touchedFiles := info.frames.Frames[frameIndex].TouchedFiles(deltas[frameIndex])
		if err := table.markTouchedFiles(transaction, frameIndex, touchedFiles, updated); err != nil {
			return err
		}
	}
	return nil
}

// upsertAggregateRows adds sums to a frame's aggregate rows, by partition then packed key: two writes
// of one partition lock their shared rows in the same order and never deadlock on them.
func (table *MariaTable) upsertAggregateRows(transaction *writeTransaction, frameIndex int, deltasByPartition map[int64]map[int64][]int64) error {
	frame := &table.dataFrames.frames.Frames[frameIndex]
	sumColumns := aggregateSumColumns(frame)
	partitions := make([]int64, 0, len(deltasByPartition))
	for partition := range deltasByPartition {
		partitions = append(partitions, partition)
	}
	slices.Sort(partitions)
	args, rowCount := []any{}, 0
	for _, partition := range partitions {
		for _, delta := range dataframe.SortedDeltas(deltasByPartition[partition]) {
			args = append(args, partition, delta.PackedKey)
			for _, sum := range delta.Sums {
				// A week spread's day that doesn't move is NULL: a new row leaves it NULL, a stored one keeps it.
				if sum == 0 && frame.UsesWeekSpread {
					args = append(args, nil)
				} else {
					args = append(args, sum)
				}
			}
			rowCount++
		}
	}
	if rowCount == 0 {
		return nil
	}
	assignments := make([]string, 0, len(sumColumns))
	for _, sumColumn := range sumColumns {
		column := quoteName(sumColumn)
		assignment := fmt.Sprintf("%s = %s + VALUES(%s)", column, column, column)
		if frame.UsesWeekSpread {
			// Both set: their sum; one NULL: the other. A day that nets to zero goes back to NULL.
			assignment = fmt.Sprintf("%s = NULLIF(COALESCE(%s + VALUES(%s), %s, VALUES(%s)), 0)", column, column, column, column, column)
		}
		assignments = append(assignments, assignment)
	}
	rowPlaceholders := "(" + strings.TrimSuffix(strings.Repeat("?, ", 2+len(sumColumns)), ", ") + ")"
	statement := fmt.Sprintf("INSERT INTO %s (`partition_id`, `packed_key`, %s) VALUES %s ON DUPLICATE KEY UPDATE %s",
		table.dataFrames.aggregateTables[frameIndex].qualifiedName(), quotedNames(sumColumns),
		strings.TrimSuffix(strings.Repeat(rowPlaceholders+", ", rowCount), ", "), strings.Join(assignments, ", "))
	if err := transaction.queue(statement, args...); err != nil {
		return fmt.Errorf("table %q frame %q: writing its aggregate rows: %w", table.Name, frame.Name, err)
	}
	return nil
}

// deleteEmptiedAggregateRows deletes the rows the deltas touched whose sums net to zero (every day NULL
// with a week spread). Their file's mark tells a client holding it that the file changed, so an
// emptied row is not kept. Queued with the upsert, it costs no round trip.
func (table *MariaTable) deleteEmptiedAggregateRows(transaction *writeTransaction, frameIndex int, deltasByPartition map[int64]map[int64][]int64) error {
	frame := &table.dataFrames.frames.Frames[frameIndex]
	touchedConditions, args := []string{}, []any{}
	for _, partition := range slices.Sorted(maps.Keys(deltasByPartition)) {
		packedKeys := []any{}
		for _, delta := range dataframe.SortedDeltas(deltasByPartition[partition]) {
			packedKeys = append(packedKeys, delta.PackedKey)
		}
		if len(packedKeys) > 0 {
			touchedConditions = append(touchedConditions, "(`partition_id` = ? AND `packed_key` IN ("+strings.TrimSuffix(strings.Repeat("?, ", len(packedKeys)), ", ")+"))")
			args = append(append(args, partition), packedKeys...)
		}
	}
	if len(touchedConditions) == 0 {
		return nil
	}
	emptiedConditions := []string{}
	for _, sumColumn := range aggregateSumColumns(frame) {
		if frame.UsesWeekSpread {
			emptiedConditions = append(emptiedConditions, quoteName(sumColumn)+" IS NULL")
		} else {
			emptiedConditions = append(emptiedConditions, quoteName(sumColumn)+" = 0")
		}
	}
	statement := fmt.Sprintf("DELETE FROM %s WHERE (%s) AND %s", table.dataFrames.aggregateTables[frameIndex].qualifiedName(),
		strings.Join(touchedConditions, " OR "), strings.Join(emptiedConditions, " AND "))
	if err := transaction.queue(statement, args...); err != nil {
		return fmt.Errorf("table %q frame %q: deleting its emptied aggregate rows: %w", table.Name, frame.Name, err)
	}
	return nil
}

// maxFileMarksPerStatement bounds the files one statement on a file marks table names.
const maxFileMarksPerStatement = 500

// fileMarkCondition is the WHERE of a set of files of a marks or file cache table, by primary key, its
// columns qualified by tableAlias when not empty.
func fileMarkCondition(tableAlias string, files []dataframe.FileMark) (string, []any) {
	prefix := ""
	if tableAlias != "" {
		prefix = tableAlias + "."
	}
	fileCondition := "(" + prefix + "`partition_id` = ? AND " + prefix + "`part` = ? AND " + prefix + "`file_key` = ?)"
	conditions, args := make([]string, len(files)), make([]any, 0, len(files)*3)
	for position, file := range files {
		conditions[position] = fileCondition
		args = append(args, file.Partition, file.Part, file.FileKey)
	}
	return "(" + strings.Join(conditions, " OR ") + ")", args
}

// markTouchedFiles stamps the files a write moved with its moment, in file order, so two writes mark
// their shared files in the same order. Every sale of a company and day marks one row, so the marks
// are read first, without a lock (read committed): a mark already at the moment is left alone, a
// stale one moves by UPDATE … WHERE updated < ? (under read committed a semi-consistent read: it skips,
// without waiting, a row another writer stamped to the moment and committed), and a missing one is
// inserted. The read costs the write one round trip.
func (table *MariaTable) markTouchedFiles(transaction *writeTransaction, frameIndex int, files []dataframe.FileMark, updated int32) error {
	marksTable := table.dataFrames.fileMarkTables[frameIndex].qualifiedName()
	for chunkStart := 0; chunkStart < len(files); chunkStart += maxFileMarksPerStatement {
		chunk := files[chunkStart:min(chunkStart+maxFileMarksPerStatement, len(files))]
		condition, args := fileMarkCondition("", chunk)
		rows, err := transaction.QueryContext(transaction.ctx, "SELECT `partition_id`, `part`, `file_key`, `updated` FROM "+marksTable+" WHERE "+condition, args...)
		if err != nil {
			return fmt.Errorf("%s: reading the file marks: %w", marksTable, err)
		}
		storedUpdated := map[dataframe.FileMark]int64{}
		for rows.Next() {
			var stored dataframe.FileMark
			var storedMoment int64
			if err := rows.Scan(&stored.Partition, &stored.Part, &stored.FileKey, &storedMoment); err != nil {
				rows.Close()
				return err
			}
			storedUpdated[stored] = storedMoment
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}

		missingFiles, staleFiles := []dataframe.FileMark{}, []dataframe.FileMark{}
		for _, file := range chunk {
			storedMoment, isStored := storedUpdated[file]
			switch {
			case !isStored:
				missingFiles = append(missingFiles, file)
			case storedMoment < int64(updated):
				staleFiles = append(staleFiles, file)
			}
		}
		if len(missingFiles) > 0 {
			insertArgs := make([]any, 0, len(missingFiles)*4)
			for _, file := range missingFiles {
				insertArgs = append(insertArgs, file.Partition, file.Part, file.FileKey, updated)
			}
			// Another write may insert it first: then the later moment wins.
			statement := "INSERT INTO " + marksTable + " (`partition_id`, `part`, `file_key`, `updated`) VALUES " +
				strings.TrimSuffix(strings.Repeat("(?, ?, ?, ?), ", len(missingFiles)), ", ") +
				" ON DUPLICATE KEY UPDATE `updated` = GREATEST(`updated`, VALUES(`updated`))"
			if err := transaction.queue(statement, insertArgs...); err != nil {
				return fmt.Errorf("%s: inserting %d file mark(s): %w", marksTable, len(missingFiles), err)
			}
		}
		if len(staleFiles) > 0 {
			staleCondition, staleArgs := fileMarkCondition("", staleFiles)
			statement := "UPDATE " + marksTable + " SET `updated` = ? WHERE `updated` < ? AND " + staleCondition
			if err := transaction.queue(statement, append([]any{updated, updated}, staleArgs...)...); err != nil {
				return fmt.Errorf("%s: updating %d file mark(s): %w", marksTable, len(staleFiles), err)
			}
		}
	}
	return nil
}

/* Reads */

// frameOfRequest resolves the frame and the selection a request names.
func (table *MariaTable) frameOfRequest(request db.FrameRequest) (*dataframe.Frame, dataframe.Selection, error) {
	if table.dataFrames == nil || table.dataFrames.frames.FrameNamed(request.Frame) == nil {
		return nil, dataframe.Selection{}, fmt.Errorf("table %q has no DataFrame %q", table.Name, request.Frame)
	}
	frame := table.dataFrames.frames.FrameNamed(request.Frame)
	if request.Selection != nil {
		// FrameSQL declares a frame's Part as its first key: its selection names the Part range first.
		if frame.Part != nil {
			return frame, frame.SelectionOfLeadingPart(*request.Selection), nil
		}
		return frame, *request.Selection, nil
	}
	filters := request.Filters
	if frame.IsProjected {
		// A ToFrames frame's Keys are its frame struct's field names: a filter on a record column
		// selects the key of the same field name.
		filters = slices.Clone(filters)
		for position, filter := range filters {
			if column := table.ColumnsMap[filter.Column]; column != nil && !column.IsNil() {
				filters[position].Column = column.GetInfo().FieldName
			}
		}
	}
	selection, err := db.FrameSelection(frame, filters)
	return frame, selection, err
}

// readAggregateRows reads the aggregate rows of a table partition in a selection's partition_id and
// packed-key ranges, ascending.
func (table *MariaTable) readAggregateRows(frame *dataframe.Frame, partition int64, selection dataframe.Selection) ([]dataframe.AggregateRow, error) {
	fromPartition, toPartition := frame.PartitionRange(partition, selection)
	fromKey, toKey := frame.PackedKeyRange(selection)
	return table.readAggregateRowsWhere(frame, "`partition_id` BETWEEN ? AND ? AND `packed_key` BETWEEN ? AND ?",
		[]any{fromPartition, toPartition, fromKey, toKey})
}

// readAggregateRanges reads the aggregate rows of the given ranges (AggregateRangesOf, ascending and
// disjoint), ascending: a statement per chunk of ranges, each a primary-key range. No range, no read.
func (table *MariaTable) readAggregateRanges(frame *dataframe.Frame, ranges []dataframe.AggregateRange) ([]dataframe.AggregateRow, error) {
	aggregateRows := []dataframe.AggregateRow{}
	for chunkStart := 0; chunkStart < len(ranges); chunkStart += maxFileMarksPerStatement {
		chunk := ranges[chunkStart:min(chunkStart+maxFileMarksPerStatement, len(ranges))]
		conditions, args := make([]string, len(chunk)), make([]any, 0, len(chunk)*3)
		for position, aggregateRange := range chunk {
			conditions[position] = "(`partition_id` = ? AND `packed_key` BETWEEN ? AND ?)"
			args = append(args, aggregateRange.Partition, aggregateRange.FromKey, aggregateRange.ToKey)
		}
		chunkRows, err := table.readAggregateRowsWhere(frame, strings.Join(conditions, " OR "), args)
		if err != nil {
			return nil, err
		}
		aggregateRows = append(aggregateRows, chunkRows...)
	}
	return aggregateRows, nil
}

// readAggregateRowsWhere reads the aggregate rows a WHERE selects, ascending. A week spread's NULL
// days read as 0.
func (table *MariaTable) readAggregateRowsWhere(frame *dataframe.Frame, where string, args []any) ([]dataframe.AggregateRow, error) {
	pool, err := sharedConnection()
	if err != nil {
		return nil, err
	}
	sumColumns := aggregateSumColumns(frame)
	selectedSums := quotedNames(sumColumns)
	if frame.UsesWeekSpread {
		coalescedSums := make([]string, len(sumColumns))
		for position, sumColumn := range sumColumns {
			coalescedSums[position] = "COALESCE(" + quoteName(sumColumn) + ", 0)"
		}
		selectedSums = strings.Join(coalescedSums, ", ")
	}
	rows, err := pool.QueryContext(context.Background(), fmt.Sprintf("SELECT `partition_id`, `packed_key`, %s FROM %s WHERE %s ORDER BY `partition_id`, `packed_key`",
		selectedSums, table.dataFrames.aggregateTables[frame.Index].qualifiedName(), where), args...)
	if err != nil {
		return nil, fmt.Errorf("table %q frame %q: reading its aggregate rows: %w", table.Name, frame.Name, err)
	}
	defer rows.Close()
	aggregateRows := []dataframe.AggregateRow{}
	for rows.Next() {
		row := dataframe.AggregateRow{Sums: make([]int64, len(sumColumns))}
		targets := []any{&row.Partition, &row.PackedKey}
		for position := range row.Sums {
			targets = append(targets, &row.Sums[position])
		}
		if err := rows.Scan(targets...); err != nil {
			return nil, err
		}
		aggregateRows = append(aggregateRows, row)
	}
	return aggregateRows, rows.Err()
}

// readSelectionFileMarks reads the file marks of a table partition in a selection's range
// (FileMarkRange), by Part then file key: one row per file, whatever its rows. A derived frame reads
// its source's marks; a frame with UseFileCache takes from its file cache the `updated` each cached
// file was built at (BuiltUpdated).
func (table *MariaTable) readSelectionFileMarks(frame *dataframe.Frame, partition int64, selection dataframe.Selection) ([]dataframe.FileMark, error) {
	pool, err := sharedConnection()
	if err != nil {
		return nil, err
	}
	storedFrame := storedFrameOf(frame)
	fromPart, toPart, fromFileKey, toFileKey := storedFrame.FileMarkRange(selection)
	marksTable := table.dataFrames.fileMarkTables[storedFrame.Index].qualifiedName()
	builtUpdated, cacheJoin := "0", ""
	if frame.UsesFileCache {
		builtUpdated = "COALESCE(c.`built_updated`, 0)"
		cacheJoin = " LEFT JOIN " + table.dataFrames.fileCacheTables[frame.Name].qualifiedName() +
			" c ON c.`partition_id` = m.`partition_id` AND c.`part` = m.`part` AND c.`file_key` = m.`file_key`"
	}
	rows, err := pool.QueryContext(context.Background(), "SELECT m.`part`, m.`file_key`, m.`updated`, "+builtUpdated+" FROM "+marksTable+" m"+cacheJoin+
		" WHERE m.`partition_id` = ? AND m.`part` BETWEEN ? AND ? AND m.`file_key` BETWEEN ? AND ? ORDER BY m.`part`, m.`file_key`",
		partition, fromPart, toPart, fromFileKey, toFileKey)
	if err != nil {
		return nil, fmt.Errorf("%s: reading the file marks: %w", marksTable, err)
	}
	defer rows.Close()
	marks := []dataframe.FileMark{}
	for rows.Next() {
		mark := dataframe.FileMark{Partition: partition}
		if err := rows.Scan(&mark.Part, &mark.FileKey, &mark.Updated, &mark.BuiltUpdated); err != nil {
			return nil, err
		}
		marks = append(marks, mark)
	}
	return marks, rows.Err()
}

func (table *MariaTable) readFrameRows(request db.FrameRequest) ([]dataframe.Row, *dataframe.Frame, error) {
	frame, selection, err := table.frameOfRequest(request)
	if err != nil {
		return nil, nil, err
	}
	if frame.Source != nil {
		return nil, nil, fmt.Errorf("table %q frame %q is derived from %q: it answers ReadChanged only", table.Name, frame.Name, frame.Source.Name)
	}
	aggregateRows, err := table.readAggregateRows(frame, int64(request.Partition), selection)
	if err != nil {
		return nil, nil, err
	}
	rows := frame.RowsOfAggregate(aggregateRows, selection)
	if request.Selection != nil && frame.Part != nil {
		rows = dataframe.WithLeadingPart(rows)
	}
	return rows, frame, nil
}

// readFrameChanged answers a client holding raw files: it reads the file marks of the selection, plans
// there which files the client must receive (PlanChangedFiles), takes the current cached ones (with
// UseFileCache) and reads the aggregate rows of the rest only, then caches the ones it built. A client
// whose copies are all current costs one read of the marks. The reads are not one snapshot: a write
// committed between them stamped its mark after the answer's snapshot (now − TargetLag), so the next
// read resends its file, and a cache saved meanwhile no longer matches its mark. A derived frame
// plans and encodes with its own columns over its source's marks and aggregate rows.
func (table *MariaTable) readFrameChanged(request db.FrameRequest, heldGeneration, heldFiles string) (dataframe.ChangedFiles, error) {
	frame, selection, err := table.frameOfRequest(request)
	if err != nil {
		return dataframe.ChangedFiles{}, err
	}
	held, err := dataframe.ParseHeldFiles(heldFiles)
	if err != nil {
		return dataframe.ChangedFiles{}, err
	}
	partition := int64(request.Partition)
	marks, err := table.readSelectionFileMarks(frame, partition, selection)
	if err != nil {
		return dataframe.ChangedFiles{}, err
	}
	plan := frame.PlanChangedFiles(marks, selection, heldGeneration, held)
	cachedContents := map[dataframe.FileMark][]byte{}
	if frame.UsesFileCache {
		if cachedContents, err = table.readCachedFiles(frame, plan.Send); err != nil {
			return dataframe.ChangedFiles{}, err
		}
	}
	storedFrame := storedFrameOf(frame)
	aggregateRows, err := table.readAggregateRanges(storedFrame, storedFrame.AggregateRangesOf(partition, plan.UncachedFiles(cachedContents)))
	if err != nil {
		return dataframe.ChangedFiles{}, err
	}
	now := utils.SUnixTimeOf(db.Now())
	answer, builtContents, err := frame.ChangedFilesOfPlan(plan, aggregateRows, cachedContents, selection, now)
	if err != nil {
		return dataframe.ChangedFiles{}, err
	}
	table.cacheBuiltFiles(frame, builtContents, now)
	return answer, nil
}

// readCachedFiles reads the cached files of the marks whose cache is current (HasCurrentCache), by
// mark. The statement checks again that the cache matches the mark: a file changed since the marks
// were read is left out, and its rows are read instead.
func (table *MariaTable) readCachedFiles(frame *dataframe.Frame, marks []dataframe.FileMark) (map[dataframe.FileMark][]byte, error) {
	cachedContents := map[dataframe.FileMark][]byte{}
	markByFile := map[[2]int64]dataframe.FileMark{}
	cachedMarks := []dataframe.FileMark{}
	for _, mark := range marks {
		if mark.HasCurrentCache() {
			markByFile[[2]int64{mark.Part, mark.FileKey}] = mark
			cachedMarks = append(cachedMarks, mark)
		}
	}
	if len(cachedMarks) == 0 {
		return cachedContents, nil
	}
	pool, err := sharedConnection()
	if err != nil {
		return nil, err
	}
	marksTable := table.dataFrames.fileMarkTables[storedFrameOf(frame).Index].qualifiedName()
	cacheTable := table.dataFrames.fileCacheTables[frame.Name].qualifiedName()
	for chunkStart := 0; chunkStart < len(cachedMarks); chunkStart += maxFileMarksPerStatement {
		chunk := cachedMarks[chunkStart:min(chunkStart+maxFileMarksPerStatement, len(cachedMarks))]
		condition, args := fileMarkCondition("c", chunk)
		rows, err := pool.QueryContext(context.Background(), "SELECT c.`part`, c.`file_key`, c.`data` FROM "+cacheTable+" c JOIN "+marksTable+
			" m ON m.`partition_id` = c.`partition_id` AND m.`part` = c.`part` AND m.`file_key` = c.`file_key`"+
			" WHERE c.`built_updated` = m.`updated` AND "+condition, args...)
		if err != nil {
			return nil, fmt.Errorf("%s: reading the cached files: %w", cacheTable, err)
		}
		for rows.Next() {
			var part, fileKey int64
			var content []byte
			if err := rows.Scan(&part, &fileKey, &content); err != nil {
				rows.Close()
				return nil, err
			}
			// The scan target is reused by the driver: the content is copied, empty for a file without rows.
			cachedContents[markByFile[[2]int64{part, fileKey}]] = append([]byte{}, content...)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return cachedContents, nil
}

// cacheBuiltFiles keeps the files a ReadChanged built that are cacheable (IsCacheable), each labelled
// with the `updated` it was built at, in one transaction (one round trip). Each is written only while
// its mark still holds that `updated` (INSERT … SELECT from the mark: under read committed a consistent
// read, which locks no mark and waits on no writer), so a file whose mark moved since is left alone. A
// failed save only logs: the answer already has its files.
func (table *MariaTable) cacheBuiltFiles(frame *dataframe.Frame, builtContents map[dataframe.FileMark][]byte, now int64) {
	cacheableMarks := []dataframe.FileMark{}
	for mark := range builtContents {
		if frame.IsCacheable(mark, now) {
			cacheableMarks = append(cacheableMarks, mark)
		}
	}
	if len(cacheableMarks) == 0 {
		return
	}
	marksTable := table.dataFrames.fileMarkTables[storedFrameOf(frame).Index].qualifiedName()
	cacheTable := table.dataFrames.fileCacheTables[frame.Name].qualifiedName()
	slices.SortFunc(cacheableMarks, func(left, right dataframe.FileMark) int {
		return cmp.Or(cmp.Compare(left.Part, right.Part), cmp.Compare(left.FileKey, right.FileKey))
	})
	statement := "INSERT INTO " + cacheTable + " (`partition_id`, `part`, `file_key`, `built_updated`, `data`)" +
		" SELECT `partition_id`, `part`, `file_key`, `updated`, ? FROM " + marksTable +
		" WHERE `partition_id` = ? AND `part` = ? AND `file_key` = ? AND `updated` = ?" +
		" ON DUPLICATE KEY UPDATE `built_updated` = VALUES(`built_updated`), `data` = VALUES(`data`)"
	err := runTransaction(func(transaction *writeTransaction) error {
		for _, mark := range cacheableMarks {
			if err := transaction.queue(statement, builtContents[mark], mark.Partition, mark.Part, mark.FileKey, mark.Updated); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		fmt.Println("DataFrame file cache: saving", len(cacheableMarks), "file(s) of", table.Name, frame.Name, "failed:", err)
	}
}

// setFrameRowKey sets the frame's Keys, Rows and Part columns of the key record. A ToFrames frame
// names a frame struct's fields, not the record's: its rows leave the key empty.
func (table *MariaTable) setFrameRowKey(frame *dataframe.Frame, keyPointer unsafe.Pointer, row dataframe.Row) {
	if frame.IsProjected {
		return
	}
	if frame.Part != nil {
		column := table.ColumnsMap[frame.Part.FieldName]
		column.SetValue(keyPointer, db.CoerceManagedInteger(column, row.Part))
	}
	for keyIndex, key := range frame.Keys {
		column := table.ColumnsMap[key.FieldName]
		column.SetValue(keyPointer, db.CoerceManagedInteger(column, row.Keys[keyIndex]))
	}
	for rowIndex, rowColumn := range frame.Rows {
		column := table.ColumnsMap[rowColumn.FieldName]
		column.SetValue(keyPointer, db.CoerceManagedInteger(column, row.RowValues[rowIndex]))
	}
}

/* Rebuilds */

// frameShapesTableSpec is `<database>._frame_shapes`: the shape each aggregate table was built with.
func frameShapesTableSpec(database string) tableSpec {
	return tableSpec{database: database, name: "_frame_shapes",
		columns:    []columnSpec{{"aggregate_table", keyedStringType, true}, {"shape", keyedStringType, true}},
		primaryKey: []string{"aggregate_table"}}
}

// deployFrameAggregates rebuilds, after the tables are homologated, every aggregate table of the
// table whose shape is not the one `_frame_shapes` records (a new frame, a bumped Version, a new sum,
// other widths): the table is recreated, its rows recomputed from the records, and the shape recorded.
func (table *MariaTable) deployFrameAggregates(pool *sql.DB) error {
	shapesTable := frameShapesTableSpec(table.Namespace).qualifiedName()
	for frameIndex := range table.dataFrames.frames.Frames {
		frame := &table.dataFrames.frames.Frames[frameIndex]
		aggregateSpec := table.dataFrames.aggregateTables[frameIndex]
		if frame.Shared != nil {
			if err := table.deploySharedFrame(pool, shapesTable, frameIndex); err != nil {
				return err
			}
			continue
		}
		storedShape, err := storedFrameShape(pool, shapesTable, aggregateSpec.name)
		if err != nil {
			return err
		}
		if storedShape == aggregateTableShape(frame) {
			continue
		}
		fmt.Printf("mariadbdriver deploy: rebuilding %q (frame %q)\n", aggregateSpec.name, frame.Name)
		if err := recreateAggregateTable(pool, aggregateSpec); err != nil {
			return err
		}
		if err := table.rebuildFrameAggregates(nil, []int{frameIndex}); err != nil {
			return err
		}
		if err := recordFrameShape(pool, shapesTable, aggregateSpec.name, aggregateTableShape(frame)); err != nil {
			return fmt.Errorf("table %q frame %q: recording its shape: %w", table.Name, frame.Name, err)
		}
	}
	// A file cache of another shape is emptied: a derived frame's files change with its Derive (its
	// Version) while its source's marks stay, so its cached files would still match them. A shared
	// frame's cache follows its layout: a table refilling its rows marks every file again, which makes
	// its cached copies stale anyway.
	for _, frame := range table.dataFrames.cachedFrames() {
		cacheTable := table.dataFrames.fileCacheTables[frame.Name]
		cacheShape := frame.AggregateShape()
		if frame.Shared != nil {
			cacheShape = frame.Shared.LayoutShape
		}
		storedShape, err := storedFrameShape(pool, shapesTable, cacheTable.name)
		if err != nil {
			return err
		}
		if storedShape == cacheShape {
			continue
		}
		if _, err := pool.ExecContext(context.Background(), "DELETE FROM "+cacheTable.qualifiedName()); err != nil {
			return fmt.Errorf("table %q frame %q: emptying its file cache: %w", table.Name, frame.Name, err)
		}
		if err := recordFrameShape(pool, shapesTable, cacheTable.name, cacheShape); err != nil {
			return fmt.Errorf("table %q frame %q: recording its file cache shape: %w", table.Name, frame.Name, err)
		}
	}
	return nil
}

// deploySharedFrame keeps a shared frame's two shapes (dataframe/shared.go): its layout, under the
// aggregate table's name, and each table's, under "<aggregate table>:<table>". A new layout recreates
// the aggregate table and forgets every table's shape, so each one refills its rows as it deploys; a
// table whose ToFrames changed (its Version) refills only its own rows.
func (table *MariaTable) deploySharedFrame(pool *sql.DB, shapesTable string, frameIndex int) error {
	frame := &table.dataFrames.frames.Frames[frameIndex]
	aggregateSpec := table.dataFrames.aggregateTables[frameIndex]
	layoutShape := frame.Shared.LayoutShape + "-file-marks"
	storedLayout, err := storedFrameShape(pool, shapesTable, aggregateSpec.name)
	if err != nil {
		return err
	}
	if storedLayout != layoutShape {
		fmt.Printf("mariadbdriver deploy: recreating shared %q\n", aggregateSpec.name)
		if err := recreateAggregateTable(pool, aggregateSpec); err != nil {
			return err
		}
		// '_' is a LIKE wildcard: escaped, the pattern matches this table's members only.
		membersPattern := strings.ReplaceAll(aggregateSpec.name, "_", `\_`) + ":%"
		if _, err := pool.ExecContext(context.Background(), "DELETE FROM "+shapesTable+" WHERE `aggregate_table` LIKE ?", membersPattern); err != nil {
			return fmt.Errorf("shared frame %q: forgetting its tables' shapes: %w", frame.Name, err)
		}
		if err := recordFrameShape(pool, shapesTable, aggregateSpec.name, layoutShape); err != nil {
			return fmt.Errorf("shared frame %q: recording its layout: %w", frame.Name, err)
		}
	}
	memberKey := aggregateSpec.name + ":" + table.Name
	storedMemberShape, err := storedFrameShape(pool, shapesTable, memberKey)
	if err != nil {
		return err
	}
	if storedMemberShape == aggregateTableShape(frame) {
		return nil
	}
	fmt.Printf("mariadbdriver deploy: refilling %q's rows of shared %q\n", table.Name, aggregateSpec.name)
	if err := table.rebuildFrameAggregates(nil, []int{frameIndex}); err != nil {
		return err
	}
	if err := recordFrameShape(pool, shapesTable, memberKey, aggregateTableShape(frame)); err != nil {
		return fmt.Errorf("table %q shared frame %q: recording its shape: %w", table.Name, frame.Name, err)
	}
	return nil
}

// recreateAggregateTable drops and creates an aggregate table. Recreated, not altered: a removed or
// renamed sum column would stay behind as NOT NULL.
func recreateAggregateTable(pool *sql.DB, aggregateSpec tableSpec) error {
	if err := executeDeployStatements(pool, []string{"DROP TABLE IF EXISTS " + aggregateSpec.qualifiedName()}); err != nil {
		return err
	}
	_, _, err := homologateTable(pool, aggregateSpec, nil)
	return err
}

// storedFrameShape is the shape `_frame_shapes` records under key, "" when none.
func storedFrameShape(pool *sql.DB, shapesTable, key string) (string, error) {
	var storedShape string
	err := pool.QueryRowContext(context.Background(), "SELECT `shape` FROM "+shapesTable+" WHERE `aggregate_table` = ?", key).Scan(&storedShape)
	if err == sql.ErrNoRows {
		return "", nil
	}
	return storedShape, err
}

// recordFrameShape records a shape in `_frame_shapes` under key.
func recordFrameShape(pool *sql.DB, shapesTable, key, shape string) error {
	_, err := pool.ExecContext(context.Background(), "INSERT INTO "+shapesTable+" (`aggregate_table`, `shape`) VALUES (?, ?) ON DUPLICATE KEY UPDATE `shape` = VALUES(`shape`)",
		key, shape)
	return err
}

// rebuildFrameAggregates recomputes the aggregate rows of the given frames from the records: of one
// partition, or of every one when partition is nil. Read committed takes no gap locks, so only a table
// lock keeps writers off the aggregate rows: LOCK TABLES takes the aggregate tables WRITE and the main
// table READ (LOCK TABLES must name every table the session touches), and writers wait until it
// commits. A writer under way finishes first. A lock cycle with one is a deadlock (1213), which
// runTransaction retries.
func (table *MariaTable) rebuildFrameAggregates(partition *int64, frameIndexes []int) error {
	info := table.dataFrames
	partitionName := quoteName(table.GetPartKey().GetName())
	return runTransaction(func(transaction *writeTransaction) error {
		lockedTables := []string{}
		for _, frameIndex := range frameIndexes {
			lockedTables = append(lockedTables, info.aggregateTables[frameIndex].qualifiedName(), info.fileMarkTables[frameIndex].qualifiedName())
		}
		if err := transaction.lockTables("LOCK TABLES " + strings.Join(lockedTables, " WRITE, ") + " WRITE, " + table.qualifiedName() + " READ"); err != nil {
			return err
		}
		updated := db.ManagedUnixTime()
		for _, frameIndex := range frameIndexes {
			frame := &info.frames.Frames[frameIndex]
			conditions, args := []string{}, []any{}
			if partition != nil {
				// A frame with a Part keeps the table partition across a range of partition_id.
				fromPartition, toPartition := frame.PartitionsOf(*partition)
				conditions, args = append(conditions, "`partition_id` BETWEEN ? AND ?"), append(args, fromPartition, toPartition)
			}
			// A shared frame's table holds other tables' rows too: only this table's go.
			if frame.Shared != nil {
				conditions = append(conditions, ownedRowsCondition(frame))
			}
			statement := "DELETE FROM " + info.aggregateTables[frameIndex].qualifiedName()
			if len(conditions) > 0 {
				statement += " WHERE " + strings.Join(conditions, " AND ")
			}
			if err := transaction.queue(statement, args...); err != nil {
				return err
			}
			// The marks go too: a held file the rebuild leaves without rows has no mark, so a client is
			// answered it empty; every rebuilt file is marked anew below. A shared frame's marks also
			// mark the other tables' files, so they stay, stamped with the rebuild's moment: a client
			// holding any file of the partition receives it again.
			marksStatement, marksArgs := "DELETE FROM "+info.fileMarkTables[frameIndex].qualifiedName(), []any{}
			if frame.Shared != nil {
				marksStatement, marksArgs = "UPDATE "+info.fileMarkTables[frameIndex].qualifiedName()+" SET `updated` = ?", []any{updated}
			}
			if partition != nil {
				marksStatement, marksArgs = marksStatement+" WHERE `partition_id` = ?", append(marksArgs, *partition)
			}
			if err := transaction.queue(marksStatement, marksArgs...); err != nil {
				return err
			}
		}
		deltas := make([]map[int64]map[int64][]int64, len(info.frames.Frames))
		for _, frameIndex := range frameIndexes {
			deltas[frameIndex] = map[int64]map[int64][]int64{}
		}
		storedColumns := []storedColumn{}
		storedNames := []string{}
		for _, stored := range table.storedColumns {
			if stored.hasField() {
				storedColumns, storedNames = append(storedColumns, stored), append(storedNames, stored.name)
			}
		}
		statement, args := fmt.Sprintf("SELECT %s FROM %s", quotedNames(storedNames), table.qualifiedName()), []any{}
		if partition != nil {
			statement, args = statement+" WHERE "+partitionName+" = ?", []any{*partition}
		}
		sink := recordSink{
			recordType: info.recordType,
			newRecord:  func() unsafe.Pointer { return reflect.New(info.recordType).UnsafePointer() },
			appendRecord: func(record unsafe.Pointer) {
				recordPartition := db.ConvertToInt64(table.GetPartKey().GetRawValue(record))
				recordLines, err := info.frames.LinesOf(record)
				for _, frameIndex := range frameIndexes {
					frame := &info.frames.Frames[frameIndex]
					if err == nil {
						err = frame.AddLines(deltas[frameIndex], recordPartition, recordLines[frameIndex], 1)
					}
					if err != nil {
						panic(fmt.Errorf("table %q frame %q: rebuilding its aggregate rows: %w", table.Name, frame.Name, err))
					}
				}
			},
		}
		if err := table.queryIntoWith(transaction, transaction.ctx, statement, args, storedColumns, sink); err != nil {
			return err
		}
		for _, frameIndex := range frameIndexes {
			if err := table.upsertAggregateRows(transaction, frameIndex, deltas[frameIndex]); err != nil {
				return err
			}
			if err := table.insertRebuiltFileMarks(transaction, frameIndex, info.frames.Frames[frameIndex].TouchedFiles(deltas[frameIndex]), updated); err != nil {
				return err
			}
		}
		return nil
	})
}

// ownedRowsCondition selects the aggregate rows of a shared frame this table owns, by the OwnerRow
// value its packed key holds (dataframe.Frame.OwnerFilter).
func ownedRowsCondition(frame *dataframe.Frame) string {
	shift, mask, ownedValues := frame.OwnerFilter()
	values := make([]string, len(ownedValues))
	for position, value := range ownedValues {
		values[position] = strconv.FormatInt(value, 10)
	}
	return fmt.Sprintf("((`packed_key` >> %d) & %d) IN (%s)", shift, mask, strings.Join(values, ", "))
}

// insertRebuiltFileMarks marks every file a rebuild wrote, under the table lock, by chunks. Its marks
// were deleted first, but a shared frame keeps the other tables' marks, already at the rebuild's moment.
func (table *MariaTable) insertRebuiltFileMarks(transaction *writeTransaction, frameIndex int, files []dataframe.FileMark, updated int32) error {
	marksTable := table.dataFrames.fileMarkTables[frameIndex].qualifiedName()
	for chunkStart := 0; chunkStart < len(files); chunkStart += maxFileMarksPerStatement {
		chunk := files[chunkStart:min(chunkStart+maxFileMarksPerStatement, len(files))]
		args := make([]any, 0, len(chunk)*4)
		for _, file := range chunk {
			args = append(args, file.Partition, file.Part, file.FileKey, updated)
		}
		statement := "INSERT INTO " + marksTable + " (`partition_id`, `part`, `file_key`, `updated`) VALUES " +
			strings.TrimSuffix(strings.Repeat("(?, ?, ?, ?), ", len(chunk)), ", ") + " ON DUPLICATE KEY UPDATE `updated` = VALUES(`updated`)"
		if err := transaction.queue(statement, args...); err != nil {
			return fmt.Errorf("%s: inserting %d file mark(s): %w", marksTable, len(chunk), err)
		}
	}
	return nil
}
