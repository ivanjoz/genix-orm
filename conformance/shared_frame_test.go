//go:build (mariadb || postgres) && !oceanbase

package conformance

import (
	"cmp"
	"os"
	"slices"
	"testing"

	"github.com/ivanjoz/genix-orm/dataframe"
	"github.com/ivanjoz/genix-orm/db"
)

// A shared frame is written by two tables into one aggregate table (db.SharedFrame): the sales own
// Kind 1 (open) and 2 (settled), the expenses Kind 10. Reads through either table answer the sum of
// both; a rebuild of one keeps the other's rows; a line of a Kind the table doesn't own fails its write.

type sharedCashFrame struct {
	Date   int16 `frame:"part,13"`
	SiteID int16 `frame:"key,10"`
	Kind   int8  `frame:"row,6"`
	Amount int32 `frame:"sum"`
}

var sharedCashFrameDeclaration = db.DeclareSharedFrame[sharedCashFrame](db.SharedFrame{
	Name: "shared-cash", Version: 1, UseWeekSpread: true, OwnerRow: "Kind"})

type sharedSaleRecord struct {
	TableStruct[sharedSaleSchema, sharedSaleRecord]
	CompanyID int32 `db:"company_id"`
	ID        int32 `db:"id"`
	Date      int16 `db:"date"`
	SiteID    int16 `db:"site_id"`
	Amount    int32 `db:"amount"`
	Debt      int32 `db:"debt"`
	Status    int8  `db:"status"`
	Updated   int32 `json:"upd,omitempty"`
}

type sharedSaleSchema struct {
	TableStruct[sharedSaleSchema, sharedSaleRecord]
	CompanyID db.Col[*sharedSaleSchema, int32]
	ID        db.Col[*sharedSaleSchema, int32]
	Date      db.Col[*sharedSaleSchema, int16]
	SiteID    db.Col[*sharedSaleSchema, int16]
	Amount    db.Col[*sharedSaleSchema, int32]
	Debt      db.Col[*sharedSaleSchema, int32]
	Status    db.Col[*sharedSaleSchema, int8]
	Updated   db.Col[*sharedSaleSchema, int32]
}

func (e sharedSaleSchema) GetSchema() db.TableSchema {
	return db.TableSchema{
		ID: 12030, Name: "conformance_shared_sales", Partition: e.CompanyID, Keys: db.Cols(e.ID),
		DataFrames: []db.DataFrame{{Shared: sharedCashFrameDeclaration, Version: 1, OwnedRows: []int64{1, 2},
			ToFrames: db.ToFrames((*sharedSaleRecord).toSharedCashFrames)}},
	}
}

// toSharedCashFrames splits a sale into its open part (Kind 1) and its settled part (Kind 2).
func (e *sharedSaleRecord) toSharedCashFrames(lines []sharedCashFrame) []sharedCashFrame {
	if e.Status == 0 {
		return lines
	}
	if e.Debt != 0 {
		lines = append(lines, sharedCashFrame{Date: e.Date, SiteID: e.SiteID, Kind: 1, Amount: e.Debt})
	}
	if e.Amount != e.Debt {
		lines = append(lines, sharedCashFrame{Date: e.Date, SiteID: e.SiteID, Kind: 2, Amount: e.Amount - e.Debt})
	}
	return lines
}

type sharedExpenseRecord struct {
	TableStruct[sharedExpenseSchema, sharedExpenseRecord]
	CompanyID int32 `db:"company_id"`
	ID        int32 `db:"id"`
	Date      int16 `db:"date"`
	SiteID    int16 `db:"site_id"`
	Amount    int32 `db:"amount"`
	// WrongKind makes the expense write a Kind it doesn't own (0: its own, 10).
	WrongKind int8  `db:"wrong_kind"`
	Status    int8  `db:"status"`
	Updated   int32 `json:"upd,omitempty"`
}

type sharedExpenseSchema struct {
	TableStruct[sharedExpenseSchema, sharedExpenseRecord]
	CompanyID db.Col[*sharedExpenseSchema, int32]
	ID        db.Col[*sharedExpenseSchema, int32]
	Date      db.Col[*sharedExpenseSchema, int16]
	SiteID    db.Col[*sharedExpenseSchema, int16]
	Amount    db.Col[*sharedExpenseSchema, int32]
	WrongKind db.Col[*sharedExpenseSchema, int8]
	Status    db.Col[*sharedExpenseSchema, int8]
	Updated   db.Col[*sharedExpenseSchema, int32]
}

func (e sharedExpenseSchema) GetSchema() db.TableSchema {
	return db.TableSchema{
		ID: 12031, Name: "conformance_shared_expenses", Partition: e.CompanyID, Keys: db.Cols(e.ID),
		DataFrames: []db.DataFrame{{Shared: sharedCashFrameDeclaration, Version: 1, OwnedRows: []int64{10},
			ToFrames: db.ToFrames((*sharedExpenseRecord).toSharedCashFrames)}},
	}
}

func (e *sharedExpenseRecord) toSharedCashFrames(lines []sharedCashFrame) []sharedCashFrame {
	if e.Status == 0 {
		return lines
	}
	kind := cmp.Or(e.WrongKind, 10)
	return append(lines, sharedCashFrame{Date: e.Date, SiteID: e.SiteID, Kind: kind, Amount: -e.Amount})
}

type sharedCashRow struct {
	Date   int16
	SiteID int16
	Kind   int8
	Amount int64
}

func compareSharedCashRows(left, right sharedCashRow) int {
	return cmp.Or(cmp.Compare(left.Date, right.Date), cmp.Compare(left.SiteID, right.SiteID), cmp.Compare(left.Kind, right.Kind))
}

// expectedSharedCashRows is the brute force: the lines of company 2's live records in [fromDate, toDate], summed.
func expectedSharedCashRows(sales []sharedSaleRecord, expenses []sharedExpenseRecord, fromDate, toDate int16) []sharedCashRow {
	sums := map[sharedCashRow]int64{}
	add := func(companyID int32, lines []sharedCashFrame) {
		for _, line := range lines {
			if companyID == 2 && line.Date >= fromDate && line.Date <= toDate {
				sums[sharedCashRow{Date: line.Date, SiteID: line.SiteID, Kind: line.Kind}] += int64(line.Amount)
			}
		}
	}
	for _, sale := range sales {
		add(sale.CompanyID, sale.toSharedCashFrames(nil))
	}
	for _, expense := range expenses {
		add(expense.CompanyID, expense.toSharedCashFrames(nil))
	}
	rows := []sharedCashRow{}
	for row, amount := range sums {
		if amount != 0 {
			row.Amount = amount
			rows = append(rows, row)
		}
	}
	slices.SortFunc(rows, compareSharedCashRows)
	return rows
}

func TestSharedFrame(t *testing.T) {
	if os.Getenv("GENIX_CONFORMANCE") != "1" {
		t.Skip("set GENIX_CONFORMANCE=1 to run the conformance suite")
	}
	saleController := makeController[sharedSaleRecord, sharedSaleSchema]()
	expenseController := makeController[sharedExpenseRecord, sharedExpenseSchema]()
	resetAndDeploy(t, saleController, expenseController)
	saleTable, expenseTable := db.TableOf[sharedSaleRecord](), db.TableOf[sharedExpenseRecord]()

	// 2026-11-16 (UnixDay 20773) is a Monday.
	sales := []sharedSaleRecord{
		{CompanyID: 2, ID: 1, Date: 20773, SiteID: 1, Amount: 1000, Debt: 400, Status: 1},
		{CompanyID: 2, ID: 2, Date: 20773, SiteID: 1, Amount: 500, Status: 1},
		{CompanyID: 2, ID: 3, Date: 20775, SiteID: 2, Amount: 300, Debt: 300, Status: 1},
		{CompanyID: 3, ID: 4, Date: 20773, SiteID: 1, Amount: 9999, Status: 1}, // another company
	}
	expenses := []sharedExpenseRecord{
		{CompanyID: 2, ID: 1, Date: 20773, SiteID: 1, Amount: 70, Status: 1},
		{CompanyID: 2, ID: 2, Date: 20781, SiteID: 1, Amount: 25, Status: 1}, // the next week
	}
	if err := db.Upsert(&sales); err != nil {
		t.Fatal(err)
	}
	if err := db.Upsert(&expenses); err != nil {
		t.Fatal(err)
	}

	checkReads := func(step string) {
		t.Helper()
		expected := expectedSharedCashRows(sales, expenses, 20773, 20781)
		readThrough := map[string]func() ([]sharedCashRow, error){
			"sales": func() ([]sharedCashRow, error) {
				rows, _, err := db.QueryFrame[sharedSaleRecord](2, "shared-cash").
					Between(saleTable.Date, 20773, 20781).Between(saleTable.SiteID, 0, 10).ExecRows()
				return sharedCashRowsOf(rows), err
			},
			"expenses": func() ([]sharedCashRow, error) {
				rows, _, err := db.QueryFrame[sharedExpenseRecord](2, "shared-cash").
					Between(expenseTable.Date, 20773, 20781).Between(expenseTable.SiteID, 0, 10).ExecRows()
				return sharedCashRowsOf(rows), err
			},
		}
		for throughName, read := range readThrough {
			got, err := read()
			if err != nil {
				t.Fatalf("%s, read through the %s: %v", step, throughName, err)
			}
			if !slices.Equal(got, expected) {
				t.Fatalf("%s, read through the %s:\n got      %+v\n expected %+v", step, throughName, got, expected)
			}
		}
	}
	checkReads("after the inserts")

	// A second deploy finds both shapes recorded: nothing is refilled, nothing doubles.
	deployAgain(t, saleController, expenseController)
	checkReads("after deploying again")

	// Collecting a sale moves its amount from the open row to the settled one.
	sales[0].Debt = 0
	if err := db.Update(&[]sharedSaleRecord{{CompanyID: 2, ID: 1, Debt: 0}}, saleTable.Debt); err != nil {
		t.Fatal(err)
	}
	expenses[0].Status = 0
	if err := db.Update(&[]sharedExpenseRecord{{CompanyID: 2, ID: 1, Status: 0}}, expenseTable.Status); err != nil {
		t.Fatal(err)
	}
	checkReads("after the updates")

	// A rebuild of one table deletes and recomputes only its rows: the other's stay, none doubles.
	if err := expenseController.RebuildDataFramesPartition(2); err != nil {
		t.Fatal(err)
	}
	checkReads("after rebuilding the expenses")
	if err := saleController.RebuildDataFramesPartition(2); err != nil {
		t.Fatal(err)
	}
	checkReads("after rebuilding the sales")

	// A Kind the table doesn't own fails the write.
	wrongExpense := []sharedExpenseRecord{{CompanyID: 2, ID: 3, Date: 20773, SiteID: 1, Amount: 5, WrongKind: 1, Status: 1}}
	if err := db.Upsert(&wrongExpense); err == nil {
		t.Fatal("an expense writing the sales' Kind 1 must fail")
	}
	checkReads("after the refused write")

	if body, err := db.QueryFrame[sharedExpenseRecord](2, "shared-cash").Equals(expenseTable.Date, 20773).
		Between(expenseTable.SiteID, 0, 10).ExecChanged("", ""); err != nil || len(body) == 0 {
		t.Fatalf("ReadChanged of one day: %d bytes, %v", len(body), err)
	}
}

func sharedCashRowsOf(rows []dataframe.Row) []sharedCashRow {
	cashRows := make([]sharedCashRow, len(rows))
	for position, row := range rows {
		cashRows[position] = sharedCashRow{Date: int16(row.Part), SiteID: int16(row.Keys[0]), Kind: int8(row.RowValues[0]), Amount: row.Sums[0]}
	}
	slices.SortFunc(cashRows, compareSharedCashRows)
	return cashRows
}
