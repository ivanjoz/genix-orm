//go:build (mariadb || postgres) && !oceanbase

package conformance

import (
	"cmp"
	"os"
	"slices"
	"testing"

	"github.com/ivanjoz/genix-orm/db"
)

// A frame with a Part keeps it in the aggregate table's partition_id, which only the SQL drivers have:
// no Scylla golden file can record it, so this test checks the reads against a brute-force sum of the
// records it wrote.

type framePartRecord struct {
	TableStruct[framePartSchema, framePartRecord]
	CompanyID int32 `db:"company_id"`
	ID        int32 `db:"id"`
	Date      int16 `db:"date"`
	SiteID    int16 `db:"site_id"`
	ProductID int32 `db:"product_id"`
	Units     int32 `db:"units"`
	Status    int8  `db:"status"`
	Updated   int32 `json:"upd,omitempty"`
}

type framePartSchema struct {
	TableStruct[framePartSchema, framePartRecord]
	CompanyID db.Col[*framePartSchema, int32]
	ID        db.Col[*framePartSchema, int32]
	Date      db.Col[*framePartSchema, int16]
	SiteID    db.Col[*framePartSchema, int16]
	ProductID db.Col[*framePartSchema, int32]
	Units     db.Col[*framePartSchema, int32]
	Status    db.Col[*framePartSchema, int8]
	Updated   db.Col[*framePartSchema, int32]
}

func (e framePartSchema) GetSchema() db.TableSchema {
	return db.TableSchema{
		ID:        12020,
		Name:      "conformance_frame_part_records",
		Partition: e.CompanyID,
		Keys:      db.Cols(e.ID),
		DataFrames: []db.DataFrame{{
			// One row per (company, week): the Date's 15 bits hold the week, Units spreads over 7 INT columns.
			Name: "units-by-week", Part: e.Date, UseWeekSpread: true,
			Keys: db.Cols(e.SiteID), Rows: db.Cols(e.ProductID), Sums: db.Cols(e.Units), Count: true,
		}, {
			// One row per (company, day), in a BIGINT partition_id.
			Name: "units-by-day", Part: e.Date, UseInt64Part: true,
			Keys: db.Cols(e.SiteID), Rows: db.Cols(e.ProductID), Sums: db.Cols(e.Units),
		}},
	}
}

type framePartRow struct {
	Date      int16
	SiteID    int16
	ProductID int32
	Units     int64
}

// expectedFramePartRows is the brute force: the live records of company 2 in [fromDate, toDate], summed.
func expectedFramePartRows(records []framePartRecord, fromDate, toDate int16) []framePartRow {
	sums := map[framePartRow]int64{}
	for _, record := range records {
		if record.CompanyID == 2 && record.Status != 0 && record.Date >= fromDate && record.Date <= toDate {
			sums[framePartRow{Date: record.Date, SiteID: record.SiteID, ProductID: record.ProductID}] += int64(record.Units)
		}
	}
	rows := []framePartRow{}
	for row, units := range sums {
		if units != 0 {
			row.Units = units
			rows = append(rows, row)
		}
	}
	slices.SortFunc(rows, func(left, right framePartRow) int {
		return cmp.Or(cmp.Compare(left.Date, right.Date), cmp.Compare(left.SiteID, right.SiteID), cmp.Compare(left.ProductID, right.ProductID))
	})
	return rows
}

// TestDataFramePart: reads of a range of days, across two weeks, match the records after inserts, an
// update, a soft delete and a rebuild, for a week-spread frame and a daily one; ReadChanged takes one day.
func TestDataFramePart(t *testing.T) {
	if os.Getenv("GENIX_CONFORMANCE") != "1" {
		t.Skip("set GENIX_CONFORMANCE=1 to run the conformance suite")
	}
	controller := makeController[framePartRecord, framePartSchema]()
	resetAndDeploy(t, controller)
	checkDataFramePart(t, controller)
}

// checkDataFramePart is TestDataFramePart on a deployed, empty conformance_frame_part_records.
func checkDataFramePart(t *testing.T, controller db.Controller) {
	table := db.TableOf[framePartRecord]()

	// 2026-11-16 (UnixDay 20773) is a Monday: the days cross into the next week on 20780.
	records := []framePartRecord{
		{CompanyID: 2, ID: 1, Date: 20773, SiteID: 1, ProductID: 7, Units: 40, Status: 1},
		{CompanyID: 2, ID: 2, Date: 20775, SiteID: 1, ProductID: 7, Units: -12, Status: 1},
		{CompanyID: 2, ID: 3, Date: 20775, SiteID: 1, ProductID: 8, Units: 5, Status: 1},
		{CompanyID: 2, ID: 4, Date: 20775, SiteID: 2, ProductID: 7, Units: 9, Status: 1},
		{CompanyID: 2, ID: 5, Date: 20780, SiteID: 1, ProductID: 7, Units: 3, Status: 1},
		{CompanyID: 2, ID: 6, Date: 20782, SiteID: 1, ProductID: 7, Units: 100, Status: 1}, // past the read
		{CompanyID: 3, ID: 7, Date: 20775, SiteID: 1, ProductID: 7, Units: 1000, Status: 1}, // another company
	}
	if err := db.Upsert(&records); err != nil {
		t.Fatal(err)
	}

	checkReads := func(step string) {
		t.Helper()
		expected := expectedFramePartRows(records, 20774, 20781)
		for _, frameName := range []string{"units-by-week", "units-by-day"} {
			rows, err := db.QueryFrame[framePartRecord](2, frameName).
				Between(table.Date, 20774, 20781).Between(table.SiteID, 0, 10).Exec()
			if err != nil {
				t.Fatalf("%s %s: %v", step, frameName, err)
			}
			got := []framePartRow{}
			for _, row := range rows {
				got = append(got, framePartRow{Date: row.Key.Date, SiteID: row.Key.SiteID, ProductID: row.Key.ProductID, Units: row.Sum(table.Units)})
			}
			if !slices.Equal(got, expected) {
				t.Fatalf("%s %s:\n got      %+v\n expected %+v", step, frameName, got, expected)
			}
		}
	}
	checkReads("after the insert")

	records[1].Units = -20
	if err := db.Update(&[]framePartRecord{{CompanyID: 2, ID: 2, Units: -20}}, table.Units); err != nil {
		t.Fatal(err)
	}
	records[2].Status = 0
	if err := db.Update(&[]framePartRecord{{CompanyID: 2, ID: 3, Status: 0}}, table.Status); err != nil {
		t.Fatal(err)
	}
	checkReads("after the updates")

	if err := controller.RebuildDataFramesPartition(2); err != nil {
		t.Fatal(err)
	}
	checkReads("after a rebuild")

	// A read must name the Part, and ReadChanged one value of it.
	if _, err := db.QueryFrame[framePartRecord](2, "units-by-week").Between(table.SiteID, 0, 10).Exec(); err == nil {
		t.Fatal("a read without a Date filter must fail")
	}
	if _, err := db.QueryFrame[framePartRecord](2, "units-by-week").Between(table.Date, 20774, 20781).Between(table.SiteID, 0, 10).ExecChanged("", ""); err == nil {
		t.Fatal("ReadChanged over a range of days must fail")
	}
	if body, err := db.QueryFrame[framePartRecord](2, "units-by-week").Equals(table.Date, 20775).Between(table.SiteID, 0, 10).ExecChanged("", ""); err != nil || len(body) == 0 {
		t.Fatalf("ReadChanged of one day: %d bytes, %v", len(body), err)
	}
}
