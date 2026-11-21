package db

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"github.com/ivanjoz/colbin"
	"github.com/ivanjoz/genix-orm/dataframe"
)

// frameWireVectors is ../dataframe/testdata/frame_wire_vectors.json, which genix-ui's frame wire test
// reads too: the two implementations must read the same bytes. GENIX_UPDATE_VECTORS=1 rewrites it from
// makeFrameWireVectors; otherwise the encoders must still produce exactly it. It lives here and not in
// dataframe because the answers are colbin messages (EncodeChangedFiles), and dataframe has no colbin.
type frameWireVectors struct {
	Files []frameFileVector   `json:"files"`
	Wire  []frameAnswerVector `json:"wire"`
	Held  []frameHeldVector   `json:"held"`
}

type frameFileVector struct {
	Name             string    `json:"name"`
	Snapshot         int64     `json:"snapshot"`
	Slot             uint8     `json:"slot"`
	Rows             [][]int64 `json:"rows"`
	Sums             [][]int64 `json:"sums"`
	UsesZeroSumsMask bool      `json:"usesZeroSumsMask"`
	Hex              string    `json:"hex"`
}

type frameAnswerVector struct {
	Name           string                  `json:"name"`
	Generation     string                  `json:"generation"`
	RowColumnCount uint8                   `json:"rowColumnCount"`
	SumsCount      uint8                   `json:"sumsCount"`
	Snapshot       int64                   `json:"snapshot"`
	Files          []frameAnswerFileVector `json:"files"`
	Hex            string                  `json:"hex"`
}

type frameAnswerFileVector struct {
	Keys     []int64 `json:"keys"`
	Snapshot int64   `json:"snapshot"`
	Slot     uint8   `json:"slot"`
	// File names an entry of Files, whose bytes the wire carries; "" is a file without rows.
	File string `json:"file"`
}

type frameHeldVector struct {
	Files []dataframe.HeldFile `json:"files"`
	Text  string               `json:"text"`
}

// makeFrameWireVectors covers each step of the codec (one and three nested Rows columns, a block
// boundary at 128 rows, the divisor, negative sums, patches past 32 bits, constant columns, the zero
// sums mask, a file without rows), files with a slot (S3 frames) and without (table frames), and the
// wire around them.
func makeFrameWireVectors() frameWireVectors {
	single := frameFileVector{Name: "one-rows-column", Snapshot: 396172200, Slot: 7,
		Rows: [][]int64{{1001, 1002, 1005, 1100}}, Sums: [][]int64{{120, 60, 300, -40}, {10, 5, 20, 0}}}
	nested := frameFileVector{Name: "three-nested-rows-columns", Snapshot: 396172800, Slot: 255,
		Rows: make([][]int64, 3), Sums: make([][]int64, 3)}
	for row := range 130 {
		nested.Rows[0] = append(nested.Rows[0], int64(10+row/50))        // 3 activities
		nested.Rows[1] = append(nested.Rows[1], int64(row/10%5*7))       // departments under each
		nested.Rows[2] = append(nested.Rows[2], int64(1000+row*3+row%2)) // employees under each
		nested.Sums[0] = append(nested.Sums[0], int64(row%4)*1000)       // divisor 1000
		nested.Sums[1] = append(nested.Sums[1], int64(row%7-3))          // negative values
		points := int64(row % 9)
		if row == 77 || row == 129 {
			points = 5_000_000_000 // patched above the block's width
		}
		nested.Sums[2] = append(nested.Sums[2], points)
	}
	// A table frame's files carry no slot.
	empty := frameFileVector{Name: "no-rows", Snapshot: 396173000, Rows: [][]int64{{}, {}}, Sums: [][]int64{{}}}
	// A sale summary day of a table frame: products × divisor (constant 1 but for one), the sub-unit and
	// debt sums empty but one sub sum, behind the zero sums mask.
	masked := frameFileVector{Name: "zero-sums-mask", Snapshot: 396174000, UsesZeroSumsMask: true,
		Rows: [][]int64{{101, 102, 103, 107}, {1, 1, 1, 6}},
		Sums: [][]int64{{2500, 1250, 900, 4000}, {0, 0, 0, 0}, {3, 1, 2, 1}, {0, 0, 0, 4}, {0, 0, 0, 0}, {0, 0, 0, 0}}}
	vectors := frameWireVectors{Files: []frameFileVector{single, nested, empty, masked}}

	contentByName := map[string][]byte{}
	for i, vector := range vectors.Files {
		content := dataframe.EncodeFile(dataframe.File{Snapshot: vector.Snapshot, Slot: vector.Slot, Rows: vector.Rows, Sums: vector.Sums, UsesZeroSumsMask: vector.UsesZeroSumsMask})
		vectors.Files[i].Hex, contentByName[vector.Name] = hex.EncodeToString(content), content
	}
	vectors.Wire = []frameAnswerVector{
		{Name: "one-file", Generation: "P4F-6sV", RowColumnCount: 1, SumsCount: 2, Snapshot: 396172100,
			Files: []frameAnswerFileVector{{Keys: []int64{2601}, Snapshot: 396172200, Slot: 7, File: "one-rows-column"}}},
		{Name: "nested-and-empty", Generation: "P4F-6sW", RowColumnCount: 3, SumsCount: 3, Snapshot: 396172100,
			Files: []frameAnswerFileVector{
				{Keys: []int64{2601, 4}, Snapshot: 396172800, Slot: 255, File: "three-nested-rows-columns"},
				{Keys: []int64{2602, 4}, Snapshot: 396173000},
			}},
		{Name: "nothing-changed", Generation: "P4F-6sW", RowColumnCount: 3, SumsCount: 3, Snapshot: 396172100, Files: []frameAnswerFileVector{}},
		// A table frame's answer: its generation is the aggregate shape, its files have no slot.
		{Name: "table-frame-files", Generation: "3fa91c0e", RowColumnCount: 2, SumsCount: 6, Snapshot: 396174000,
			Files: []frameAnswerFileVector{
				{Keys: []int64{20500, 1}, Snapshot: 396174000, File: "zero-sums-mask"},
				{Keys: []int64{20501, 1}, Snapshot: 396174000},
			}},
	}
	for i, vector := range vectors.Wire {
		body, err := EncodeChangedFiles(answerOfVector(vector, contentByName))
		if err != nil {
			panic(err)
		}
		vectors.Wire[i].Hex = hex.EncodeToString(body)
	}
	held := []dataframe.HeldFile{{Keys: []int64{2601, 4}, Snapshot: 396172800, Slot: 255}, {Keys: []int64{2602, 4}, Snapshot: 396173000}}
	vectors.Held = []frameHeldVector{{Files: held, Text: dataframe.FormatHeldFiles(held)}}
	return vectors
}

func answerOfVector(vector frameAnswerVector, contentByName map[string][]byte) dataframe.ChangedFiles {
	answer := dataframe.ChangedFiles{Generation: vector.Generation, RowColumnCount: vector.RowColumnCount, SumsCount: vector.SumsCount, Snapshot: vector.Snapshot}
	for _, file := range vector.Files {
		answer.Files = append(answer.Files, dataframe.ChangedFile{Keys: file.Keys, Snapshot: file.Snapshot, Slot: file.Slot, Content: contentByName[file.File]})
	}
	return answer
}

func TestFrameWireVectors(t *testing.T) {
	path := "../dataframe/testdata/frame_wire_vectors.json"
	vectors := makeFrameWireVectors()
	contentByName := map[string][]byte{}
	for _, vector := range vectors.Files {
		content, _ := hex.DecodeString(vector.Hex)
		contentByName[vector.Name] = content
		decoded, err := dataframe.DecodeFile(content, len(vector.Rows), len(vector.Sums))
		if err != nil || decoded.Snapshot != vector.Snapshot || decoded.Slot != vector.Slot || decoded.UsesZeroSumsMask != vector.UsesZeroSumsMask {
			t.Fatalf("%s: %+v, %v", vector.Name, decoded, err)
		}
		if len(vector.Rows[0]) > 0 && (!reflect.DeepEqual(decoded.Rows, vector.Rows) || !reflect.DeepEqual(decoded.Sums, vector.Sums)) {
			t.Fatalf("%s does not read back", vector.Name)
		}
	}
	// Each answer reads back through colbin as the answer it was written from.
	for _, vector := range vectors.Wire {
		body, _ := hex.DecodeString(vector.Hex)
		var decoded dataframe.ChangedFiles
		if err := colbin.Unmarshal(body, &decoded); err != nil {
			t.Fatalf("%s: %v", vector.Name, err)
		}
		expected := answerOfVector(vector, contentByName)
		if decoded.Generation != expected.Generation || decoded.RowColumnCount != expected.RowColumnCount || decoded.SumsCount != expected.SumsCount ||
			decoded.Snapshot != expected.Snapshot || len(decoded.Files) != len(expected.Files) {
			t.Fatalf("%s: decoded %+v", vector.Name, decoded)
		}
		for position, file := range decoded.Files {
			expectedFile := expected.Files[position]
			if !reflect.DeepEqual(file.Keys, expectedFile.Keys) || file.Snapshot != expectedFile.Snapshot || file.Slot != expectedFile.Slot ||
				string(file.Content) != string(expectedFile.Content) {
				t.Fatalf("%s file %d: decoded %+v", vector.Name, position, file)
			}
		}
	}
	written, err := json.MarshalIndent(vectors, "", "\t")
	if err != nil {
		t.Fatal(err)
	}
	written = append(written, '\n')
	if os.Getenv("GENIX_UPDATE_VECTORS") == "1" {
		if err := os.WriteFile(path, written, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	stored, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(stored) != string(written) {
		t.Fatalf("%s is out of date with the codec: rerun with GENIX_UPDATE_VECTORS=1 and check genix-ui's frame.wire.test.ts", path)
	}
}
