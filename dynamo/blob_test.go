package dynamo

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
)

type compressedBlobRecord struct {
	ID   int32  `cb:"1"`
	Text string `cb:"2"`
}

// TestCompressedBlobRoundTrip: a CompressZstd blob decodes to the same record, is smaller than its
// colbin for repetitive text, and encodes to the same bytes twice (Modify compares blobs).
func TestCompressedBlobRoundTrip(t *testing.T) {
	plainMeta := &tableMeta{recordType: reflect.TypeFor[compressedBlobRecord]()}
	compressedMeta := &tableMeta{recordType: plainMeta.recordType, compressZstd: true}
	record := &compressedBlobRecord{ID: 7, Text: strings.Repeat("inserting row 123 into table x\n", 500)}

	plainBlob, err := plainMeta.encodeBlob(record)
	if err != nil {
		t.Fatal(err)
	}
	compressedBlob, err := compressedMeta.encodeBlob(record)
	if err != nil {
		t.Fatal(err)
	}
	if len(compressedBlob)*10 > len(plainBlob) {
		t.Fatalf("compressed %d bytes, colbin %d: expected at least 10x smaller", len(compressedBlob), len(plainBlob))
	}
	secondBlob, _ := compressedMeta.encodeBlob(record)
	if !bytes.Equal(compressedBlob, secondBlob) {
		t.Fatal("zstd encoding is not deterministic")
	}
	decoded := &compressedBlobRecord{}
	if err := compressedMeta.decodeBlob(compressedBlob, decoded); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded, record) {
		t.Fatalf("decoded %+v", decoded)
	}
}
