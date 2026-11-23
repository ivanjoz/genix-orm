package dynamo

import (
	"fmt"

	"github.com/ivanjoz/colbin"
	"github.com/klauspost/compress/zstd"
)

// The "d" blob of a record: colbin, wrapped in zstd when the schema sets CompressZstd. Every path
// that reads or writes "d" goes through encodeBlob / decodeBlob, so a compressed table stays
// transparent to the rest of the ORM.
//
// EncodeAll is deterministic for the same input and settings: Modify relies on it to tell an
// unchanged record by comparing blobs (modify.go), and so does the write cache.

// Both are safe for concurrent EncodeAll / DecodeAll calls.
var (
	zstdBlobEncoder, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	zstdBlobDecoder, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(0))
)

// encodeBlob serializes a record (a *E) into the bytes stored in "d".
func (m *tableMeta) encodeBlob(record any) ([]byte, error) {
	blob, err := colbin.Marshal(record)
	if err != nil {
		return nil, fmt.Errorf("db: colbin marshaling %s: %w", m.recordType.Name(), err)
	}
	if m.compressZstd {
		blob = zstdBlobEncoder.EncodeAll(blob, nil)
	}
	return blob, nil
}

// decodeBlob reads the bytes stored in "d" into dst (a *E).
func (m *tableMeta) decodeBlob(blob []byte, dst any) error {
	colbinBlob, err := m.decompressBlob(blob)
	if err != nil {
		return err
	}
	if err := colbin.Unmarshal(colbinBlob, dst); err != nil {
		return fmt.Errorf("db: colbin unmarshaling %s: %w", m.recordType.Name(), err)
	}
	return nil
}

// decompressBlob returns the colbin bytes of a stored blob: itself on an uncompressed table.
func (m *tableMeta) decompressBlob(blob []byte) ([]byte, error) {
	if !m.compressZstd {
		return blob, nil
	}
	colbinBlob, err := zstdBlobDecoder.DecodeAll(blob, nil)
	if err != nil {
		return nil, fmt.Errorf("db: zstd decoding %s: %w", m.recordType.Name(), err)
	}
	return colbinBlob, nil
}
