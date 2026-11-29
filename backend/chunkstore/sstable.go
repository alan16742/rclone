package chunkstore

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/object"
	"github.com/zeebo/xxh3"
)

var (
	crc32cTable = crc32.MakeTable(crc32.Castagnoli)
	zstdOnce    sync.Once
	zstdEnc     *zstd.Encoder
	zstdDec     *zstd.Decoder
)

func getZstd() (*zstd.Encoder, *zstd.Decoder) {
	zstdOnce.Do(func() {
		var err error
		zstdEnc, err = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
		if err != nil {
			panic(fmt.Sprintf("chunkstore: init zstd encoder: %v", err))
		}
		zstdDec, err = zstd.NewReader(nil)
		if err != nil {
			panic(fmt.Sprintf("chunkstore: init zstd decoder: %v", err))
		}
	})
	return zstdEnc, zstdDec
}

// ------------------------------------------------------------
// Identifiers, keys, and record encoding
// ------------------------------------------------------------

type recordKind uint8

const (
	kindTombstone   recordKind = 0
	kindDir         recordKind = 1
	kindChunkedFile recordKind = 2
	kindAnchorClaim recordKind = 3
)

const (
	flagHasExtMeta  uint8 = 1 << 0
	flagHasExtraTLV uint8 = 1 << 1
	flagWasDir      uint8 = 1 << 2
	flagHasDirGen   uint8 = 1 << 3
)

type indexRecord struct {
	parentAnchor string
	name         string
	writeTsMs    int64
	opID         [opIDLen]byte
	kind         recordKind
	wasDir       bool   // kindTombstone only: whether deleted target was a directory
	dirGen       uint32 // kindDir and kindTombstone (wasDir): directory incarnation counter
	mtimeMs      int64
	anchor       string // kindDir only
	fileID       string // kindChunkedFile only
	size         int64  // kindChunkedFile only
	chunkSize    int64  // kindChunkedFile only
	extMetaID    string // optional 16-char base36
	extraTLV     []byte // forward-compatible optional payload
}

func (r *indexRecord) keyBytes() []byte {
	return encodeRecordKey(r.parentAnchor, r.name)
}

func (r *indexRecord) clone() *indexRecord {
	cp := *r
	if len(r.extraTLV) > 0 {
		cp.extraTLV = append([]byte(nil), r.extraTLV...)
	}
	return &cp
}

func encodeRecordKey(parentAnchor, name string) []byte {
	b := make([]byte, len(parentAnchor)+1+len(name))
	copy(b, parentAnchor)
	b[len(parentAnchor)] = 0
	copy(b[len(parentAnchor)+1:], name)
	return b
}

func decodeRecordKey(key []byte) (parentAnchor, name string, ok bool) {
	if len(key) < anchorLen+2 || key[anchorLen] != 0 {
		return "", "", false
	}
	return string(key[:anchorLen]), string(key[anchorLen+1:]), true
}

func anchorPrefix(anchor string) []byte {
	b := make([]byte, len(anchor)+1)
	copy(b, anchor)
	b[len(anchor)] = 0
	return b
}

func encodeRecordValue(r *indexRecord) []byte {
	var flags uint8
	if r.extMetaID != "" {
		flags |= flagHasExtMeta
	}
	if len(r.extraTLV) > 0 {
		flags |= flagHasExtraTLV
	}
	if r.kind == kindTombstone && r.wasDir {
		flags |= flagWasDir
	}
	if (r.kind == kindDir || (r.kind == kindTombstone && r.wasDir)) && r.dirGen > 0 {
		flags |= flagHasDirGen
	}

	buf := make([]byte, 0, 96)
	buf = binary.AppendVarint(buf, r.writeTsMs)
	buf = append(buf, r.opID[:]...)
	buf = append(buf, byte(r.kind), flags)

	switch r.kind {
	case kindTombstone, kindAnchorClaim:
		// Version header and kind/flags only (optional dirGen appended below).
	case kindDir:
		buf = binary.AppendVarint(buf, r.mtimeMs)
		buf = append(buf, r.anchor...)
	case kindChunkedFile:
		buf = binary.AppendVarint(buf, r.mtimeMs)
		buf = append(buf, r.fileID...)
		buf = binary.AppendVarint(buf, r.size)
		buf = binary.AppendVarint(buf, r.chunkSize)
	}

	if flags&flagHasDirGen != 0 {
		buf = binary.AppendUvarint(buf, uint64(r.dirGen))
	}
	if flags&flagHasExtMeta != 0 {
		buf = append(buf, r.extMetaID...)
	}
	if flags&flagHasExtraTLV != 0 {
		buf = binary.AppendUvarint(buf, uint64(len(r.extraTLV)))
		buf = append(buf, r.extraTLV...)
	}
	return buf
}

func decodeRecordValue(parentAnchor, name string, data []byte) (*indexRecord, error) {
	pos := 0
	readVarint := func() (int64, error) {
		v, n := binary.Varint(data[pos:])
		if n <= 0 {
			return 0, errors.New("corrupt record varint")
		}
		pos += n
		return v, nil
	}
	readUvarint := func() (uint64, error) {
		v, n := binary.Uvarint(data[pos:])
		if n <= 0 {
			return 0, errors.New("corrupt record uvarint")
		}
		pos += n
		return v, nil
	}
	readFixed := func(n int) ([]byte, error) {
		if pos+n > len(data) {
			return nil, errors.New("truncated record field")
		}
		out := data[pos : pos+n]
		pos += n
		return out, nil
	}

	writeTsMs, err := readVarint()
	if err != nil {
		return nil, err
	}
	opBytes, err := readFixed(opIDLen)
	if err != nil {
		return nil, err
	}
	kf, err := readFixed(2)
	if err != nil {
		return nil, err
	}

	rec := &indexRecord{
		parentAnchor: parentAnchor,
		name:         name,
		writeTsMs:    writeTsMs,
		kind:         recordKind(kf[0]),
	}
	copy(rec.opID[:], opBytes)
	flags := kf[1]

	switch rec.kind {
	case kindTombstone:
		rec.wasDir = flags&flagWasDir != 0
	case kindAnchorClaim:
		if parentAnchor != anchorClaimParent || len(name) != anchorLen || !isValidBase36(name) {
			return nil, errors.New("corrupt anchor claim record")
		}
	case kindDir:
		rec.mtimeMs, err = readVarint()
		if err != nil {
			return nil, err
		}
		ab, err := readFixed(anchorLen)
		if err != nil {
			return nil, err
		}
		rec.anchor = string(ab)
		if !isValidBase36(rec.anchor) || rec.anchor == rootAnchor {
			return nil, fmt.Errorf("invalid dir anchor %q", rec.anchor)
		}
	case kindChunkedFile:
		rec.mtimeMs, err = readVarint()
		if err != nil {
			return nil, err
		}
		fb, err := readFixed(fileIDLen)
		if err != nil {
			return nil, err
		}
		rec.fileID = string(fb)
		if !isValidBase36(rec.fileID) {
			return nil, fmt.Errorf("invalid file_id %q", rec.fileID)
		}
		rec.size, err = readVarint()
		if err != nil {
			return nil, err
		}
		if rec.size < 0 {
			return nil, fmt.Errorf("invalid negative file size %d", rec.size)
		}
		rec.chunkSize, err = readVarint()
		if err != nil {
			return nil, err
		}
		if rec.chunkSize <= 0 {
			return nil, fmt.Errorf("invalid chunk_size %d", rec.chunkSize)
		}
	default:
		return nil, fmt.Errorf("unknown record kind %d", rec.kind)
	}

	if flags&flagHasDirGen != 0 {
		g, err := readUvarint()
		if err != nil {
			return nil, err
		}
		rec.dirGen = uint32(g)
	}
	if flags&flagHasExtMeta != 0 {
		eb, err := readFixed(fileIDLen)
		if err != nil {
			return nil, err
		}
		rec.extMetaID = string(eb)
		if !isValidBase36(rec.extMetaID) {
			return nil, fmt.Errorf("invalid ext_meta_id %q", rec.extMetaID)
		}
	}
	if flags&flagHasExtraTLV != 0 {
		tlvLen, err := readUvarint()
		if err != nil {
			return nil, err
		}
		if tlvLen > uint64(len(data)-pos) {
			return nil, errors.New("truncated record extra TLV")
		}
		rec.extraTLV = append([]byte(nil), data[pos:pos+int(tlvLen)]...)
		pos += int(tlvLen)
	}
	return rec, nil
}

// recordBeats reports whether candidate a supersedes b under deterministic LWW ordering.
func recordBeats(a, b *indexRecord) bool {
	if a.writeTsMs != b.writeTsMs {
		return a.writeTsMs > b.writeTsMs
	}
	return bytes.Compare(a.opID[:], b.opID[:]) > 0
}

// ------------------------------------------------------------
// Static format probe and Range read verification
// ------------------------------------------------------------

func buildFormatProbeBytes() [formatFileSize]byte {
	var b [formatFileSize]byte
	copy(b[0:8], formatHeaderMagic)
	binary.BigEndian.PutUint32(b[8:12], formatVersion)
	for i := 12; i < 48; i++ {
		b[i] = byte(0xA0 + (i % 31))
	}
	copy(b[48:56], formatTailMagic)
	binary.BigEndian.PutUint32(b[56:60], formatTailPattern)
	sum := crc32.Checksum(b[0:60], crc32cTable)
	binary.BigEndian.PutUint32(b[60:64], sum)
	return b
}

// readExactRange reads exactly length bytes starting at absolute offset and rejects
// backends that silently ignore RangeOption and return a full response.
func readExactRange(ctx context.Context, obj fs.Object, offset, length int64) ([]byte, error) {
	if offset < 0 || length < 0 {
		return nil, fmt.Errorf("invalid range [%d, +%d)", offset, length)
	}
	if length == 0 {
		return nil, nil
	}
	rc, err := obj.Open(ctx, &fs.RangeOption{Start: offset, End: offset + length - 1})
	if err != nil {
		return nil, err
	}
	buf, readErr := io.ReadAll(io.LimitReader(rc, length+1))
	closeErr := rc.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if int64(len(buf)) != length {
		return nil, fmt.Errorf("meta_remote range read returned %d bytes, expected %d (backend may ignore RangeOption)", len(buf), length)
	}
	return buf, nil
}

// verifyRangeReadSupport checks meta_remote byte-range capability via the static 64-byte idx/_format probe.
func verifyRangeReadSupport(ctx context.Context, metaFs fs.Fs) error {
	expected := buildFormatProbeBytes()
	var obj fs.Object
	created := false

	var err error
	obj, err = metaFs.NewObject(ctx, formatFilePath)
	if errors.Is(err, fs.ErrorObjectNotFound) || errors.Is(err, fs.ErrorDirNotFound) {
		_ = metaFs.Mkdir(ctx, idxDir)
		info := object.NewStaticObjectInfo(formatFilePath, time.Now().UTC(), formatFileSize, true, nil, nil)
		obj, err = metaFs.Put(ctx, bytes.NewReader(expected[:]), info)
		if err != nil {
			return fmt.Errorf("failed to initialize %s for range-read verification: %w", formatFilePath, err)
		}
		created = true
	} else if err != nil {
		return fmt.Errorf("failed to inspect %s: %w", formatFilePath, err)
	}

	cleanupIfCreated := func() {
		if created && obj != nil {
			_ = obj.Remove(ctx)
		}
	}

	if obj.Size() != formatFileSize {
		cleanupIfCreated()
		return fmt.Errorf("unexpected %s size %d (expected %d): incompatible or corrupted repository", formatFilePath, obj.Size(), formatFileSize)
	}

	// Read the last 16 bytes with explicit absolute offsets to catch both unsupported
	// RangeOption errors and silent 200-OK full-file responses.
	tail, err := readExactRange(ctx, obj, 48, 16)
	if err != nil {
		cleanupIfCreated()
		return fmt.Errorf("meta_remote does not support byte-range reads: %w", err)
	}
	if !bytes.Equal(tail, expected[48:64]) {
		cleanupIfCreated()
		return errors.New("meta_remote does not support byte-range reads: tail bytes mismatch (backend returned wrong offset or corrupted data)")
	}
	return nil
}

// ------------------------------------------------------------
// Pure-Go Range-Readable SSTable (CSST v1)
// ------------------------------------------------------------

type sstBlockMeta struct {
	firstKey []byte
	lastKey  []byte
	offset   uint64
	length   uint32
}

type sstFooter struct {
	indexOffset uint64
	indexLen    uint32
	bloomOffset uint64
	bloomLen    uint32
	entryCount  uint64
	minTsMs     int64
	maxTsMs     int64
	flags       uint32
}

type sstBloom struct {
	k       uint8
	numBits uint32
	bits    []byte
}

func newSSTBloomFromHashes(hashes []xxh3.Uint128) sstBloom {
	if len(hashes) == 0 {
		return sstBloom{k: sstBloomK, numBits: 64, bits: make([]byte, 8)}
	}
	numBits := max(uint64(len(hashes))*sstBloomBitsPerKey, 64)
	if numBits > 1<<31 {
		numBits = 1 << 31
	}
	numBytes := (numBits + 7) / 8
	numBits = numBytes * 8
	bits := make([]byte, numBytes)
	for _, h := range hashes {
		h1, h2 := h.Lo, h.Hi
		if h2 == 0 {
			h2 = 0x9e3779b97f4a7c15
		}
		for i := range uint64(sstBloomK) {
			bit := (h1 + i*h2) % numBits
			bits[bit/8] |= 1 << (bit % 8)
		}
	}
	return sstBloom{k: sstBloomK, numBits: uint32(numBits), bits: bits}
}

func (b *sstBloom) mayContain(key []byte) bool {
	if b.numBits == 0 || len(b.bits) == 0 {
		return true
	}
	h := xxh3.Hash128(key)
	h1, h2 := h.Lo, h.Hi
	if h2 == 0 {
		h2 = 0x9e3779b97f4a7c15
	}
	nb := uint64(b.numBits)
	for i := range uint64(b.k) {
		bit := (h1 + i*h2) % nb
		if b.bits[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
	}
	return true
}

func encodeSSTPayloadWithCRC(raw []byte) []byte {
	enc, _ := getZstd()
	comp := enc.EncodeAll(raw, nil)
	var flag byte
	var payload []byte
	if len(comp) < len(raw) {
		flag = sstCompZstd
		payload = comp
	} else {
		flag = sstCompRaw
		payload = raw
	}
	out := make([]byte, 1+len(payload)+4)
	out[0] = flag
	copy(out[1:], payload)
	sum := crc32.Checksum(out[:1+len(payload)], crc32cTable)
	binary.BigEndian.PutUint32(out[1+len(payload):], sum)
	return out
}

func decodeSSTPayloadWithCRC(data []byte) ([]byte, error) {
	if len(data) < 5 {
		return nil, errors.New("sst block too short")
	}
	payloadEnd := len(data) - 4
	wantCRC := binary.BigEndian.Uint32(data[payloadEnd:])
	gotCRC := crc32.Checksum(data[:payloadEnd], crc32cTable)
	if wantCRC != gotCRC {
		return nil, fmt.Errorf("sst block crc32c mismatch: got %08x want %08x", gotCRC, wantCRC)
	}
	flag := data[0]
	payload := data[1:payloadEnd]
	switch flag {
	case sstCompRaw:
		return payload, nil
	case sstCompZstd:
		_, dec := getZstd()
		return dec.DecodeAll(payload, nil)
	default:
		return nil, fmt.Errorf("unknown sst compression flag %d", flag)
	}
}

func commonPrefixLen(a, b []byte) int {
	n := min(len(a), len(b))
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

type keyedRecord struct {
	key []byte
	rec *indexRecord
}

func encodeDataBlock(records []keyedRecord) ([]byte, []byte, []byte) {
	var raw []byte
	var prevKey, firstKey, lastKey []byte
	for i, kr := range records {
		key := kr.key
		val := encodeRecordValue(kr.rec)
		if i == 0 {
			firstKey = key
		}
		lastKey = key
		shared := commonPrefixLen(prevKey, key)
		unshared := key[shared:]
		raw = binary.AppendUvarint(raw, uint64(shared))
		raw = binary.AppendUvarint(raw, uint64(len(unshared)))
		raw = binary.AppendUvarint(raw, uint64(len(val)))
		raw = append(raw, unshared...)
		raw = append(raw, val...)
		prevKey = key
	}
	return encodeSSTPayloadWithCRC(raw), firstKey, lastKey
}

func decodeDataBlock(blockBytes []byte) ([]*indexRecord, error) {
	raw, err := decodeSSTPayloadWithCRC(blockBytes)
	if err != nil {
		return nil, err
	}
	var records []*indexRecord
	var prevKey []byte
	pos := 0
	for pos < len(raw) {
		shared, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return nil, errors.New("corrupt data block shared len")
		}
		pos += n
		unsharedLen, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return nil, errors.New("corrupt data block unshared len")
		}
		pos += n
		valLen, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return nil, errors.New("corrupt data block val len")
		}
		pos += n
		if shared > uint64(len(prevKey)) || unsharedLen > uint64(len(raw)-pos) {
			return nil, errors.New("corrupt data block key bounds")
		}
		key := make([]byte, shared+unsharedLen)
		copy(key, prevKey[:shared])
		copy(key[shared:], raw[pos:pos+int(unsharedLen)])
		pos += int(unsharedLen)
		if valLen > uint64(len(raw)-pos) {
			return nil, errors.New("corrupt data block value bounds")
		}
		val := raw[pos : pos+int(valLen)]
		pos += int(valLen)

		pa, name, ok := decodeRecordKey(key)
		if !ok {
			return nil, errors.New("corrupt record key in data block")
		}
		rec, err := decodeRecordValue(pa, name, val)
		if err != nil {
			return nil, err
		}
		records = append(records, rec)
		prevKey = key
	}
	return records, nil
}

func encodeBloomBlock(b sstBloom) []byte {
	raw := make([]byte, 5+len(b.bits))
	raw[0] = b.k
	binary.BigEndian.PutUint32(raw[1:5], b.numBits)
	copy(raw[5:], b.bits)
	return encodeSSTPayloadWithCRC(raw)
}

func decodeBloomBlock(data []byte) (sstBloom, error) {
	raw, err := decodeSSTPayloadWithCRC(data)
	if err != nil {
		return sstBloom{}, err
	}
	if len(raw) < 5 {
		return sstBloom{}, errors.New("corrupt bloom block")
	}
	b := sstBloom{
		k:       raw[0],
		numBits: binary.BigEndian.Uint32(raw[1:5]),
		bits:    append([]byte(nil), raw[5:]...),
	}
	if uint64(len(b.bits))*8 < uint64(b.numBits) {
		return sstBloom{}, errors.New("truncated bloom bits")
	}
	return b, nil
}

func encodeBlockIndex(blocks []sstBlockMeta) []byte {
	var raw []byte
	raw = binary.AppendUvarint(raw, uint64(len(blocks)))
	for _, bm := range blocks {
		raw = binary.AppendUvarint(raw, uint64(len(bm.firstKey)))
		raw = append(raw, bm.firstKey...)
		raw = binary.AppendUvarint(raw, uint64(len(bm.lastKey)))
		raw = append(raw, bm.lastKey...)
		raw = binary.AppendUvarint(raw, bm.offset)
		raw = binary.AppendUvarint(raw, uint64(bm.length))
	}
	return encodeSSTPayloadWithCRC(raw)
}

func decodeBlockIndex(data []byte) ([]sstBlockMeta, error) {
	raw, err := decodeSSTPayloadWithCRC(data)
	if err != nil {
		return nil, err
	}
	pos := 0
	count, n := binary.Uvarint(raw[pos:])
	if n <= 0 {
		return nil, errors.New("corrupt block index count")
	}
	pos += n
	blocks := make([]sstBlockMeta, 0, min(count, 4096))
	for range count {
		fkLen, n := binary.Uvarint(raw[pos:])
		if n <= 0 || fkLen > uint64(len(raw)-pos-n) {
			return nil, errors.New("corrupt block index first key")
		}
		pos += n
		fk := append([]byte(nil), raw[pos:pos+int(fkLen)]...)
		pos += int(fkLen)

		lkLen, n := binary.Uvarint(raw[pos:])
		if n <= 0 || lkLen > uint64(len(raw)-pos-n) {
			return nil, errors.New("corrupt block index last key")
		}
		pos += n
		lk := append([]byte(nil), raw[pos:pos+int(lkLen)]...)
		pos += int(lkLen)

		off, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return nil, errors.New("corrupt block index offset")
		}
		pos += n
		length, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return nil, errors.New("corrupt block index len")
		}
		pos += n

		blocks = append(blocks, sstBlockMeta{
			firstKey: fk,
			lastKey:  lk,
			offset:   off,
			length:   uint32(length),
		})
	}
	return blocks, nil
}

func encodeFooter(f sstFooter) [sstFooterSize]byte {
	var b [sstFooterSize]byte
	binary.BigEndian.PutUint64(b[0:8], f.indexOffset)
	binary.BigEndian.PutUint32(b[8:12], f.indexLen)
	binary.BigEndian.PutUint64(b[12:20], f.bloomOffset)
	binary.BigEndian.PutUint32(b[20:24], f.bloomLen)
	binary.BigEndian.PutUint64(b[24:32], f.entryCount)
	binary.BigEndian.PutUint64(b[32:40], uint64(f.minTsMs))
	binary.BigEndian.PutUint64(b[40:48], uint64(f.maxTsMs))
	binary.BigEndian.PutUint32(b[48:52], f.flags)
	sum := crc32.Checksum(b[0:52], crc32cTable)
	binary.BigEndian.PutUint32(b[52:56], sum)
	copy(b[56:64], sstFooterMagic)
	return b
}

func decodeFooter(b []byte) (sstFooter, error) {
	if len(b) != sstFooterSize {
		return sstFooter{}, errors.New("invalid sst footer length")
	}
	if string(b[56:64]) != sstFooterMagic {
		return sstFooter{}, errors.New("invalid sst footer magic")
	}
	wantCRC := binary.BigEndian.Uint32(b[52:56])
	gotCRC := crc32.Checksum(b[0:52], crc32cTable)
	if wantCRC != gotCRC {
		return sstFooter{}, fmt.Errorf("sst footer crc32c mismatch: got %08x want %08x", gotCRC, wantCRC)
	}
	return sstFooter{
		indexOffset: binary.BigEndian.Uint64(b[0:8]),
		indexLen:    binary.BigEndian.Uint32(b[8:12]),
		bloomOffset: binary.BigEndian.Uint64(b[12:20]),
		bloomLen:    binary.BigEndian.Uint32(b[20:24]),
		entryCount:  binary.BigEndian.Uint64(b[24:32]),
		minTsMs:     int64(binary.BigEndian.Uint64(b[32:40])),
		maxTsMs:     int64(binary.BigEndian.Uint64(b[40:48])),
		flags:       binary.BigEndian.Uint32(b[48:52]),
	}, nil
}

// sstStreamWriter writes strictly sorted, unique-key records directly to an io.Writer
// in bounded memory (only 1 data block + 16-byte bloom hashes are retained in memory).
type sstStreamWriter struct {
	w         io.Writer
	written   uint64
	blocks    []sstBlockMeta
	keyHashes []xxh3.Uint128
	cur       []keyedRecord
	curApprox int
	count     uint64
	minTs     int64
	maxTs     int64
	closed    bool
}

func newSSTStreamWriter(w io.Writer) (*sstStreamWriter, error) {
	var hdr [sstHeaderSize]byte
	copy(hdr[0:8], sstHeaderMagic)
	binary.BigEndian.PutUint16(hdr[8:10], sstVersion)
	n, err := w.Write(hdr[:])
	if err != nil {
		return nil, err
	}
	return &sstStreamWriter{
		w:       w,
		written: uint64(n),
	}, nil
}

func (sw *sstStreamWriter) flushBlock() error {
	if len(sw.cur) == 0 {
		return nil
	}
	off := sw.written
	blkBytes, fk, lk := encodeDataBlock(sw.cur)
	n, err := sw.w.Write(blkBytes)
	if err != nil {
		return err
	}
	sw.written += uint64(n)
	sw.blocks = append(sw.blocks, sstBlockMeta{
		firstKey: fk,
		lastKey:  lk,
		offset:   off,
		length:   uint32(len(blkBytes)),
	})
	sw.cur = sw.cur[:0]
	sw.curApprox = 0
	return nil
}

func (sw *sstStreamWriter) add(rec *indexRecord) error {
	if sw.count == 0 || rec.writeTsMs < sw.minTs {
		sw.minTs = rec.writeTsMs
	}
	if sw.count == 0 || rec.writeTsMs > sw.maxTs {
		sw.maxTs = rec.writeTsMs
	}
	k := rec.keyBytes()
	sw.keyHashes = append(sw.keyHashes, xxh3.Hash128(k))
	sw.cur = append(sw.cur, keyedRecord{key: k, rec: rec})
	sw.curApprox += len(k) + 64
	sw.count++
	if sw.curApprox >= sstTargetBlockSize {
		return sw.flushBlock()
	}
	return nil
}

func (sw *sstStreamWriter) approxSize() uint64 {
	return sw.written + uint64(sw.curApprox)
}

func (sw *sstStreamWriter) finish() (uint64, error) {
	if sw.closed {
		return sw.written, nil
	}
	sw.closed = true
	if err := sw.flushBlock(); err != nil {
		return 0, err
	}
	bloomOff := sw.written
	bloomBytes := encodeBloomBlock(newSSTBloomFromHashes(sw.keyHashes))
	n, err := sw.w.Write(bloomBytes)
	if err != nil {
		return 0, err
	}
	sw.written += uint64(n)

	indexOff := sw.written
	indexBytes := encodeBlockIndex(sw.blocks)
	n, err = sw.w.Write(indexBytes)
	if err != nil {
		return 0, err
	}
	sw.written += uint64(n)

	ftr := encodeFooter(sstFooter{
		indexOffset: indexOff,
		indexLen:    uint32(len(indexBytes)),
		bloomOffset: bloomOff,
		bloomLen:    uint32(len(bloomBytes)),
		entryCount:  sw.count,
		minTsMs:     sw.minTs,
		maxTsMs:     sw.maxTs,
	})
	n, err = sw.w.Write(ftr[:])
	if err != nil {
		return 0, err
	}
	sw.written += uint64(n)
	return sw.written, nil
}

// buildSSTable constructs an immutable CSST v1 SSTable from records.
// Duplicate keys are collapsed deterministically via recordBeats.
func buildSSTable(records []*indexRecord) ([]byte, error) {
	type recordKey struct {
		parentAnchor string
		name         string
	}
	byKey := make(map[recordKey]*indexRecord, len(records))
	for _, rec := range records {
		k := recordKey{parentAnchor: rec.parentAnchor, name: rec.name}
		if prev, ok := byKey[k]; !ok || recordBeats(rec, prev) {
			byKey[k] = rec
		}
	}

	sorted := make([]*indexRecord, 0, len(byKey))
	for _, rec := range byKey {
		sorted = append(sorted, rec)
	}
	// parentAnchor has fixed length anchorLen without NUL bytes, so comparing (parentAnchor, name)
	// matches bytes.Compare on encoded keys without allocating per comparison.
	slices.SortFunc(sorted, func(a, b *indexRecord) int {
		if c := strings.Compare(a.parentAnchor, b.parentAnchor); c != 0 {
			return c
		}
		return strings.Compare(a.name, b.name)
	})

	var out bytes.Buffer
	sw, err := newSSTStreamWriter(&out)
	if err != nil {
		return nil, err
	}
	for _, rec := range sorted {
		if err := sw.add(rec); err != nil {
			return nil, err
		}
	}
	if _, err := sw.finish(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

type sstHandle struct {
	name     string
	size     int64
	metaObj  fs.Object
	footer   sstFooter
	blocks   []sstBlockMeta
	bloom    sstBloom
	fullData []byte // populated for small SSTables (<= sstSmallFileThreshold)
}

func parseSSTFull(name string, metaObj fs.Object, data []byte) (*sstHandle, error) {
	if len(data) < sstHeaderSize+sstFooterSize {
		return nil, errors.New("sst file too short")
	}
	if string(data[0:8]) != sstHeaderMagic {
		return nil, errors.New("invalid sst header magic")
	}
	ftr, err := decodeFooter(data[len(data)-sstFooterSize:])
	if err != nil {
		return nil, err
	}
	if ftr.bloomOffset+uint64(ftr.bloomLen) > uint64(len(data)-sstFooterSize) ||
		ftr.indexOffset+uint64(ftr.indexLen) > uint64(len(data)-sstFooterSize) {
		return nil, errors.New("sst footer offsets out of bounds")
	}
	bloom, err := decodeBloomBlock(data[ftr.bloomOffset : ftr.bloomOffset+uint64(ftr.bloomLen)])
	if err != nil {
		return nil, err
	}
	blocks, err := decodeBlockIndex(data[ftr.indexOffset : ftr.indexOffset+uint64(ftr.indexLen)])
	if err != nil {
		return nil, err
	}
	return &sstHandle{
		name:     name,
		size:     int64(len(data)),
		metaObj:  metaObj,
		footer:   ftr,
		blocks:   blocks,
		bloom:    bloom,
		fullData: data,
	}, nil
}

func encodeCachedSSTMeta(ftr sstFooter, bloomBytes, indexBytes []byte) []byte {
	fb := encodeFooter(ftr)
	out := make([]byte, sstFooterSize+8+len(bloomBytes)+len(indexBytes))
	copy(out[:sstFooterSize], fb[:])
	binary.BigEndian.PutUint32(out[sstFooterSize:sstFooterSize+4], uint32(len(bloomBytes)))
	binary.BigEndian.PutUint32(out[sstFooterSize+4:sstFooterSize+8], uint32(len(indexBytes)))
	copy(out[sstFooterSize+8:], bloomBytes)
	copy(out[sstFooterSize+8+len(bloomBytes):], indexBytes)
	return out
}

func decodeCachedSSTMeta(name string, size int64, obj fs.Object, data []byte) (*sstHandle, error) {
	if len(data) < sstFooterSize+8 {
		return nil, errors.New("short cached sst meta")
	}
	ftr, err := decodeFooter(data[:sstFooterSize])
	if err != nil {
		return nil, err
	}
	bLen := binary.BigEndian.Uint32(data[sstFooterSize : sstFooterSize+4])
	iLen := binary.BigEndian.Uint32(data[sstFooterSize+4 : sstFooterSize+8])
	if uint64(sstFooterSize+8)+uint64(bLen)+uint64(iLen) != uint64(len(data)) {
		return nil, errors.New("corrupt cached sst meta length")
	}
	bloom, err := decodeBloomBlock(data[sstFooterSize+8 : sstFooterSize+8+bLen])
	if err != nil {
		return nil, err
	}
	blocks, err := decodeBlockIndex(data[sstFooterSize+8+bLen:])
	if err != nil {
		return nil, err
	}
	return &sstHandle{
		name:    name,
		size:    size,
		metaObj: obj,
		footer:  ftr,
		blocks:  blocks,
		bloom:   bloom,
	}, nil
}
