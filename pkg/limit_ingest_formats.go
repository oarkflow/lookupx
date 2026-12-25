package lookupx

// Minimal pure-Go Avro OCF and Parquet readers (stdlib only).
//
// Coverage matrix (honest):
//   Avro OCF: null + deflate codecs; null/boolean/int/long/float/
//     double/bytes/string/enum/fixed/record/array/map/union/named
//     types. Snappy/xz/zstd codecs are NOT supported (error, not
//     silent corruption). Logical types decode to their primitive
//     value (e.g. timestamp-millis stays int64).
//   Parquet: flat schemas only (no nested/list/map groups);
//     PLAIN and PLAIN_DICTIONARY/RLE_DICTIONARY encodings; BOOLEAN,
//     INT32, INT64, FLOAT, DOUBLE, BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY;
//     UNCOMPRESSED, SNAPPY (pure-Go decoder), GZIP codecs; optional
//     fields via definition levels; data page v1. NOT supported:
//     DELTA encodings, BYTE_STREAM_SPLIT, data page v2, INT96,
//     nested schemas, encrypted files — all error explicitly.
//   Writers (EncodeAvroOCF, WriteParquetPlain) exist for tests,
//   fixtures, and export of the supported subset.

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
)

// ---------------- Avro ----------------

type avroSchema struct {
	Type    string // primitive name or record/array/map/union/enum/fixed
	Name    string
	Fields  []avroField
	Items   *avroSchema
	Values  *avroSchema
	Union   []*avroSchema
	Symbols []string
	Size    int
}

type avroField struct {
	Name   string
	Schema *avroSchema
}

func parseAvroSchema(raw json.RawMessage, named map[string]*avroSchema) (*avroSchema, error) {
	// string form: primitive or named reference
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		if ref, ok := named[s]; ok {
			return ref, nil
		}
		return &avroSchema{Type: s}, nil
	}
	// union form: JSON array
	var arr []json.RawMessage
	if err := json.Unmarshal(raw, &arr); err == nil {
		u := &avroSchema{Type: "union"}
		for _, el := range arr {
			sub, err := parseAvroSchema(el, named)
			if err != nil {
				return nil, err
			}
			u.Union = append(u.Union, sub)
		}
		return u, nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf("avro schema: %w", err)
	}
	var typ string
	if err := json.Unmarshal(obj["type"], &typ); err != nil {
		// type may itself be a schema object/array
		return parseAvroSchema(obj["type"], named)
	}
	sc := &avroSchema{Type: typ}
	_ = json.Unmarshal(obj["name"], &sc.Name)
	switch typ {
	case "record":
		if sc.Name != "" {
			named[sc.Name] = sc
		}
		var fields []struct {
			Name string          `json:"name"`
			Type json.RawMessage `json:"type"`
		}
		if err := json.Unmarshal(obj["fields"], &fields); err != nil {
			return nil, err
		}
		for _, f := range fields {
			sub, err := parseAvroSchema(f.Type, named)
			if err != nil {
				return nil, err
			}
			sc.Fields = append(sc.Fields, avroField{Name: f.Name, Schema: sub})
		}
	case "array":
		sub, err := parseAvroSchema(obj["items"], named)
		if err != nil {
			return nil, err
		}
		sc.Items = sub
	case "map":
		sub, err := parseAvroSchema(obj["values"], named)
		if err != nil {
			return nil, err
		}
		sc.Values = sub
	case "enum":
		_ = json.Unmarshal(obj["symbols"], &sc.Symbols)
		if sc.Name != "" {
			named[sc.Name] = sc
		}
	case "fixed":
		_ = json.Unmarshal(obj["size"], &sc.Size)
		if sc.Name != "" {
			named[sc.Name] = sc
		}
	}
	return sc, nil
}

type avroReader struct {
	buf []byte
	pos int
}

func (r *avroReader) long() (int64, error) {
	var v uint64
	var shift uint
	for {
		if r.pos >= len(r.buf) {
			return 0, io.ErrUnexpectedEOF
		}
		b := r.buf[r.pos]
		r.pos++
		v |= uint64(b&0x7f) << shift
		if b&0x80 == 0 {
			break
		}
		shift += 7
		if shift > 63 {
			return 0, errors.New("avro varint overflow")
		}
	}
	return int64(v>>1) ^ -int64(v&1), nil
}

func (r *avroReader) bytesN(n int) ([]byte, error) {
	if n < 0 || r.pos+n > len(r.buf) {
		return nil, io.ErrUnexpectedEOF
	}
	b := r.buf[r.pos : r.pos+n]
	r.pos += n
	return b, nil
}

func (r *avroReader) decode(sc *avroSchema) (any, error) {
	switch sc.Type {
	case "null":
		return nil, nil
	case "boolean":
		b, err := r.bytesN(1)
		if err != nil {
			return nil, err
		}
		return b[0] != 0, nil
	case "int", "long":
		return r.long()
	case "float":
		b, err := r.bytesN(4)
		if err != nil {
			return nil, err
		}
		return float64(math.Float32frombits(binary.LittleEndian.Uint32(b))), nil
	case "double":
		b, err := r.bytesN(8)
		if err != nil {
			return nil, err
		}
		return math.Float64frombits(binary.LittleEndian.Uint64(b)), nil
	case "bytes":
		n, err := r.long()
		if err != nil {
			return nil, err
		}
		b, err := r.bytesN(int(n))
		if err != nil {
			return nil, err
		}
		return append([]byte(nil), b...), nil
	case "string":
		n, err := r.long()
		if err != nil {
			return nil, err
		}
		b, err := r.bytesN(int(n))
		return string(b), err
	case "enum":
		i, err := r.long()
		if err != nil {
			return nil, err
		}
		if i < 0 || int(i) >= len(sc.Symbols) {
			return nil, fmt.Errorf("avro enum index %d out of range", i)
		}
		return sc.Symbols[i], nil
	case "fixed":
		b, err := r.bytesN(sc.Size)
		if err != nil {
			return nil, err
		}
		return append([]byte(nil), b...), nil
	case "record":
		out := Document{}
		for _, f := range sc.Fields {
			v, err := r.decode(f.Schema)
			if err != nil {
				return nil, err
			}
			out[f.Name] = v
		}
		return out, nil
	case "array":
		var out []any
		for {
			count, err := r.long()
			if err != nil {
				return nil, err
			}
			if count == 0 {
				return out, nil
			}
			if count < 0 {
				count = -count
				if _, err := r.long(); err != nil { // block size
					return nil, err
				}
			}
			for i := int64(0); i < count; i++ {
				v, err := r.decode(sc.Items)
				if err != nil {
					return nil, err
				}
				out = append(out, v)
			}
		}
	case "map":
		out := map[string]any{}
		for {
			count, err := r.long()
			if err != nil {
				return nil, err
			}
			if count == 0 {
				return out, nil
			}
			if count < 0 {
				count = -count
				if _, err := r.long(); err != nil {
					return nil, err
				}
			}
			for i := int64(0); i < count; i++ {
				kn, err := r.long()
				if err != nil {
					return nil, err
				}
				kb, err := r.bytesN(int(kn))
				if err != nil {
					return nil, err
				}
				v, err := r.decode(sc.Values)
				if err != nil {
					return nil, err
				}
				out[string(kb)] = v
			}
		}
	case "union":
		i, err := r.long()
		if err != nil {
			return nil, err
		}
		if i < 0 || int(i) >= len(sc.Union) {
			return nil, fmt.Errorf("avro union index %d out of range", i)
		}
		return r.decode(sc.Union[i])
	default:
		return nil, fmt.Errorf("unsupported avro type %q", sc.Type)
	}
}

// ReadAvroOCF decodes an Avro Object Container File into documents.
// The top-level schema must be a record (or union containing one).
func ReadAvroOCF(r io.Reader) ([]Document, error) {
	data, err := io.ReadAll(io.LimitReader(r, 512<<20))
	if err != nil {
		return nil, err
	}
	if len(data) < 4 || string(data[:4]) != "Obj\x01" {
		return nil, errors.New("avro: bad magic")
	}
	rd := &avroReader{buf: data, pos: 4}
	metaRaw, err := rd.decode(&avroSchema{Type: "map", Values: &avroSchema{Type: "bytes"}})
	if err != nil {
		return nil, fmt.Errorf("avro metadata: %w", err)
	}
	meta := metaRaw.(map[string]any)
	schemaJSON, ok := meta["avro.schema"].([]byte)
	if !ok {
		return nil, errors.New("avro: missing avro.schema metadata")
	}
	codec := "null"
	if c, ok := meta["avro.codec"].([]byte); ok {
		codec = string(c)
	}
	if codec != "null" && codec != "deflate" {
		return nil, fmt.Errorf("avro: unsupported codec %q (null/deflate only)", codec)
	}
	sc, err := parseAvroSchema(schemaJSON, map[string]*avroSchema{})
	if err != nil {
		return nil, err
	}
	sync, err := rd.bytesN(16)
	if err != nil {
		return nil, err
	}
	var docs []Document
	for rd.pos < len(rd.buf) {
		count, err := rd.long()
		if err != nil {
			return docs, err
		}
		size, err := rd.long()
		if err != nil {
			return docs, err
		}
		block, err := rd.bytesN(int(size))
		if err != nil {
			return docs, err
		}
		blockSync, err := rd.bytesN(16)
		if err != nil {
			return docs, err
		}
		if !bytes.Equal(blockSync, sync) {
			return docs, errors.New("avro: block sync mismatch")
		}
		if codec == "deflate" {
			fr := flate.NewReader(bytes.NewReader(block))
			block, err = io.ReadAll(fr)
			fr.Close()
			if err != nil {
				return docs, fmt.Errorf("avro deflate: %w", err)
			}
		}
		brd := &avroReader{buf: block}
		for i := int64(0); i < count; i++ {
			v, err := brd.decode(sc)
			if err != nil {
				return docs, err
			}
			doc, ok := v.(Document)
			if !ok {
				return docs, fmt.Errorf("avro: top-level schema is not a record (%T)", v)
			}
			docs = append(docs, doc)
		}
	}
	return docs, nil
}

func avroWriteLong(buf *bytes.Buffer, v int64) {
	u := uint64(v<<1) ^ uint64(v>>63)
	for u >= 0x80 {
		buf.WriteByte(byte(u) | 0x80)
		u >>= 7
	}
	buf.WriteByte(byte(u))
}

func avroEncodeValue(buf *bytes.Buffer, sc *avroSchema, v any) error {
	switch sc.Type {
	case "null":
		return nil
	case "boolean":
		b, _ := v.(bool)
		if b {
			buf.WriteByte(1)
		} else {
			buf.WriteByte(0)
		}
		return nil
	case "int", "long":
		n, err := toInt64Value(v)
		if err != nil {
			return err
		}
		avroWriteLong(buf, n)
		return nil
	case "float":
		f, _ := v.(float64)
		var b [4]byte
		binary.LittleEndian.PutUint32(b[:], math.Float32bits(float32(f)))
		buf.Write(b[:])
		return nil
	case "double":
		f, _ := v.(float64)
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], math.Float64bits(f))
		buf.Write(b[:])
		return nil
	case "bytes", "fixed":
		b, _ := v.([]byte)
		if sc.Type == "bytes" {
			avroWriteLong(buf, int64(len(b)))
		}
		buf.Write(b)
		return nil
	case "string":
		s, _ := v.(string)
		avroWriteLong(buf, int64(len(s)))
		buf.WriteString(s)
		return nil
	case "enum":
		s, _ := v.(string)
		for i, sym := range sc.Symbols {
			if sym == s {
				avroWriteLong(buf, int64(i))
				return nil
			}
		}
		return fmt.Errorf("avro enum value %q not in symbols", s)
	case "record":
		doc, ok := v.(Document)
		if !ok {
			if m, ok2 := v.(map[string]any); ok2 {
				doc = m
			} else {
				return fmt.Errorf("avro record value is %T", v)
			}
		}
		for _, f := range sc.Fields {
			if err := avroEncodeValue(buf, f.Schema, doc[f.Name]); err != nil {
				return err
			}
		}
		return nil
	case "array":
		arr, _ := v.([]any)
		if len(arr) > 0 {
			avroWriteLong(buf, int64(len(arr)))
			for _, el := range arr {
				if err := avroEncodeValue(buf, sc.Items, el); err != nil {
					return err
				}
			}
		}
		avroWriteLong(buf, 0)
		return nil
	case "map":
		m, _ := v.(map[string]any)
		if len(m) > 0 {
			avroWriteLong(buf, int64(len(m)))
			for k, val := range m {
				avroWriteLong(buf, int64(len(k)))
				buf.WriteString(k)
				if err := avroEncodeValue(buf, sc.Values, val); err != nil {
					return err
				}
			}
		}
		avroWriteLong(buf, 0)
		return nil
	case "union":
		// Pick first branch that accepts nil-ness / type match.
		for i, branch := range sc.Union {
			if (v == nil) == (branch.Type == "null") {
				avroWriteLong(buf, int64(i))
				return avroEncodeValue(buf, branch, v)
			}
		}
		return errors.New("avro union: no matching branch")
	default:
		return fmt.Errorf("unsupported avro type %q", sc.Type)
	}
}

func toInt64Value(v any) (int64, error) {
	switch t := v.(type) {
	case int64:
		return t, nil
	case int:
		return int64(t), nil
	case float64:
		return int64(t), nil
	case json.Number:
		return t.Int64()
	default:
		return 0, fmt.Errorf("avro numeric value is %T", v)
	}
}

// EncodeAvroOCF writes records as an Avro OCF (null/deflate codec).
func EncodeAvroOCF(schemaJSON string, docs []Document, codec string) ([]byte, error) {
	if codec == "" {
		codec = "null"
	}
	if codec != "null" && codec != "deflate" {
		return nil, fmt.Errorf("avro: unsupported codec %q", codec)
	}
	sc, err := parseAvroSchema(json.RawMessage(schemaJSON), map[string]*avroSchema{})
	if err != nil {
		return nil, err
	}
	var block bytes.Buffer
	for _, doc := range docs {
		if err := avroEncodeValue(&block, sc, doc); err != nil {
			return nil, err
		}
	}
	payload := block.Bytes()
	if codec == "deflate" {
		var cb bytes.Buffer
		fw, _ := flate.NewWriter(&cb, flate.DefaultCompression)
		fw.Write(payload)
		fw.Close()
		payload = cb.Bytes()
	}
	sync := []byte("lookupx-avro-syn") // 16 bytes
	var out bytes.Buffer
	out.WriteString("Obj\x01")
	meta := map[string]any{"avro.schema": []byte(schemaJSON), "avro.codec": []byte(codec)}
	if err := avroEncodeValue(&out, &avroSchema{Type: "map", Values: &avroSchema{Type: "bytes"}}, meta); err != nil {
		return nil, err
	}
	out.Write(sync)
	avroWriteLong(&out, int64(len(docs)))
	avroWriteLong(&out, int64(len(payload)))
	out.Write(payload)
	out.Write(sync)
	return out.Bytes(), nil
}

// IngestAvroOCF reads an Avro OCF and upserts records by idField.
func IngestAvroOCF(ix *Index, r io.Reader, idField string) (int, error) {
	docs, err := ReadAvroOCF(r)
	if err != nil {
		return 0, err
	}
	return upsertDocsByField(ix, docs, idField)
}

func upsertDocsByField(ix *Index, docs []Document, idField string) (int, error) {
	if idField == "" {
		idField = "id"
	}
	n := 0
	for _, doc := range docs {
		id, ok := doc[idField]
		if !ok || id == nil {
			return n, fmt.Errorf("record without %q field", idField)
		}
		// Normalize int64 -> float64 for numeric index fields.
		for k, v := range doc {
			if iv, ok := v.(int64); ok {
				doc[k] = float64(iv)
			}
		}
		if err := ix.Upsert(fmt.Sprint(id), doc); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

// ---------------- Thrift compact (Parquet metadata) ----------------

const (
	tcStop   = 0
	tcTrue   = 1
	tcFalse  = 2
	tcByte   = 3
	tcI16    = 4
	tcI32    = 5
	tcI64    = 6
	tcDouble = 7
	tcBinary = 8
	tcList   = 9
	tcSet    = 10
	tcMap    = 11
	tcStruct = 12
)

type tcReader struct {
	buf []byte
	pos int
}

func (r *tcReader) varint() (uint64, error) {
	var v uint64
	var shift uint
	for {
		if r.pos >= len(r.buf) {
			return 0, io.ErrUnexpectedEOF
		}
		b := r.buf[r.pos]
		r.pos++
		v |= uint64(b&0x7f) << shift
		if b&0x80 == 0 {
			return v, nil
		}
		shift += 7
		if shift > 63 {
			return 0, errors.New("thrift varint overflow")
		}
	}
}

func (r *tcReader) zigzag() (int64, error) {
	v, err := r.varint()
	return int64(v>>1) ^ -int64(v&1), err
}

func (r *tcReader) value(typ byte) (any, error) {
	switch typ {
	case tcTrue:
		return true, nil
	case tcFalse:
		return false, nil
	case tcByte:
		if r.pos >= len(r.buf) {
			return nil, io.ErrUnexpectedEOF
		}
		b := int8(r.buf[r.pos])
		r.pos++
		return int64(b), nil
	case tcI16, tcI32, tcI64:
		return r.zigzag()
	case tcDouble:
		if r.pos+8 > len(r.buf) {
			return nil, io.ErrUnexpectedEOF
		}
		bits := binary.BigEndian.Uint64(r.buf[r.pos:])
		r.pos += 8
		return math.Float64frombits(bits), nil
	case tcBinary:
		n, err := r.varint()
		if err != nil {
			return nil, err
		}
		if r.pos+int(n) > len(r.buf) {
			return nil, io.ErrUnexpectedEOF
		}
		b := append([]byte(nil), r.buf[r.pos:r.pos+int(n)]...)
		r.pos += int(n)
		return b, nil
	case tcList, tcSet:
		if r.pos >= len(r.buf) {
			return nil, io.ErrUnexpectedEOF
		}
		h := r.buf[r.pos]
		r.pos++
		size := int(h >> 4)
		elem := h & 0x0f
		if size == 15 {
			n, err := r.varint()
			if err != nil {
				return nil, err
			}
			size = int(n)
		}
		out := make([]any, 0, size)
		for i := 0; i < size; i++ {
			v, err := r.value(elem)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	case tcMap:
		n, err := r.varint()
		if err != nil {
			return nil, err
		}
		out := map[any]any{}
		if n == 0 {
			return out, nil
		}
		if r.pos >= len(r.buf) {
			return nil, io.ErrUnexpectedEOF
		}
		kv := r.buf[r.pos]
		r.pos++
		for i := uint64(0); i < n; i++ {
			k, err := r.value(kv >> 4)
			if err != nil {
				return nil, err
			}
			v, err := r.value(kv & 0x0f)
			if err != nil {
				return nil, err
			}
			out[k] = v
		}
		return out, nil
	case tcStruct:
		return r.structValue()
	default:
		return nil, fmt.Errorf("thrift compact: unknown type %d", typ)
	}
}

func (r *tcReader) structValue() (map[int16]any, error) {
	out := map[int16]any{}
	var lastID int16
	for {
		if r.pos >= len(r.buf) {
			return nil, io.ErrUnexpectedEOF
		}
		h := r.buf[r.pos]
		r.pos++
		if h == tcStop {
			return out, nil
		}
		typ := h & 0x0f
		delta := int16(h >> 4)
		var id int16
		if delta == 0 {
			if r.pos+2 > len(r.buf) {
				return nil, io.ErrUnexpectedEOF
			}
			id = int16(binary.BigEndian.Uint16(r.buf[r.pos:]))
			r.pos += 2
		} else {
			id = lastID + delta
		}
		lastID = id
		v, err := r.value(typ)
		if err != nil {
			return nil, err
		}
		out[id] = v
	}
}

// thrift compact writer (for WriteParquetPlain + page headers)
type tcWriter struct{ buf bytes.Buffer }

func (w *tcWriter) varint(v uint64) {
	for v >= 0x80 {
		w.buf.WriteByte(byte(v) | 0x80)
		v >>= 7
	}
	w.buf.WriteByte(byte(v))
}
func (w *tcWriter) zigzag(v int64) { w.varint(uint64(v<<1) ^ uint64(v>>63)) }

type tcField struct {
	id  int16
	typ byte
	val any
}

func (w *tcWriter) fieldValue(typ byte, v any) {
	switch typ {
	case tcTrue, tcFalse:
	case tcByte:
		w.buf.WriteByte(byte(v.(int64)))
	case tcI16, tcI32, tcI64:
		w.zigzag(v.(int64))
	case tcDouble:
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], math.Float64bits(v.(float64)))
		w.buf.Write(b[:])
	case tcBinary:
		b := v.([]byte)
		w.varint(uint64(len(b)))
		w.buf.Write(b)
	case tcList, tcSet:
		lst := v.(tcListVal)
		if len(lst.items) < 15 {
			w.buf.WriteByte(byte(len(lst.items))<<4 | lst.elem)
		} else {
			w.buf.WriteByte(0xf0 | lst.elem)
			w.varint(uint64(len(lst.items)))
		}
		for _, item := range lst.items {
			w.fieldValue(lst.elem, item)
		}
	case tcStruct:
		w.structValue(v.([]tcField))
	}
}

type tcListVal struct {
	elem  byte
	items []any
}

func (w *tcWriter) structValue(fields []tcField) {
	var lastID int16
	for _, f := range fields {
		delta := f.id - lastID
		if delta > 0 && delta <= 15 {
			w.buf.WriteByte(byte(delta)<<4 | f.typ)
		} else {
			w.buf.WriteByte(f.typ)
			var b [2]byte
			binary.BigEndian.PutUint16(b[:], uint16(f.id))
			w.buf.Write(b[:])
		}
		lastID = f.id
		w.fieldValue(f.typ, f.val)
	}
	w.buf.WriteByte(tcStop)
}

// ---------------- Snappy (raw block) ----------------

func snappyDecompress(src []byte) ([]byte, error) {
	rd := &avroReader{buf: src} // reuse varint (unsigned here, manual)
	var total uint64
	var shift uint
	for {
		if rd.pos >= len(src) {
			return nil, io.ErrUnexpectedEOF
		}
		b := src[rd.pos]
		rd.pos++
		total |= uint64(b&0x7f) << shift
		if b&0x80 == 0 {
			break
		}
		shift += 7
	}
	out := make([]byte, 0, total)
	for rd.pos < len(src) {
		tag := src[rd.pos]
		rd.pos++
		switch tag & 0x03 {
		case 0: // literal
			n := int(tag >> 2)
			switch {
			case n < 60:
				n++
			case n == 60:
				if rd.pos >= len(src) {
					return nil, io.ErrUnexpectedEOF
				}
				n = int(src[rd.pos]) + 1
				rd.pos++
			case n == 61:
				if rd.pos+2 > len(src) {
					return nil, io.ErrUnexpectedEOF
				}
				n = int(binary.LittleEndian.Uint16(src[rd.pos:])) + 1
				rd.pos += 2
			case n == 62:
				if rd.pos+3 > len(src) {
					return nil, io.ErrUnexpectedEOF
				}
				n = int(src[rd.pos]) | int(src[rd.pos+1])<<8 | int(src[rd.pos+2])<<16
				n++
				rd.pos += 3
			default:
				if rd.pos+4 > len(src) {
					return nil, io.ErrUnexpectedEOF
				}
				n = int(binary.LittleEndian.Uint32(src[rd.pos:])) + 1
				rd.pos += 4
			}
			if rd.pos+n > len(src) {
				return nil, io.ErrUnexpectedEOF
			}
			out = append(out, src[rd.pos:rd.pos+n]...)
			rd.pos += n
		case 1: // copy, 1-byte offset
			if rd.pos >= len(src) {
				return nil, io.ErrUnexpectedEOF
			}
			length := int(tag>>2&0x7) + 4
			offset := int(tag&0xe0)<<3 | int(src[rd.pos])
			rd.pos++
			if err := snappyCopy(&out, offset, length); err != nil {
				return nil, err
			}
		case 2: // copy, 2-byte offset
			if rd.pos+2 > len(src) {
				return nil, io.ErrUnexpectedEOF
			}
			length := int(tag>>2) + 1
			offset := int(binary.LittleEndian.Uint16(src[rd.pos:]))
			rd.pos += 2
			if err := snappyCopy(&out, offset, length); err != nil {
				return nil, err
			}
		case 3: // copy, 4-byte offset
			if rd.pos+4 > len(src) {
				return nil, io.ErrUnexpectedEOF
			}
			length := int(tag>>2) + 1
			offset := int(binary.LittleEndian.Uint32(src[rd.pos:]))
			rd.pos += 4
			if err := snappyCopy(&out, offset, length); err != nil {
				return nil, err
			}
		}
	}
	if uint64(len(out)) != total {
		return nil, fmt.Errorf("snappy: decoded %d bytes, header says %d", len(out), total)
	}
	return out, nil
}

func snappyCopy(out *[]byte, offset, length int) error {
	if offset <= 0 || offset > len(*out) {
		return fmt.Errorf("snappy: bad offset %d", offset)
	}
	for i := 0; i < length; i++ {
		*out = append(*out, (*out)[len(*out)-offset])
	}
	return nil
}

// ---------------- Parquet ----------------

// Parquet physical types.
const (
	pqBoolean         = 0
	pqInt32           = 1
	pqInt64           = 2
	pqInt96           = 3
	pqFloat           = 4
	pqDouble          = 5
	pqByteArray       = 6
	pqFixedLenByteArr = 7
	pqPlain           = 0
	pqPlainDictionary = 2
	pqRLEDictionary   = 8
	pqUncompressed    = 0
	pqSnappy          = 1
	pqGzip            = 2
	pqRequired        = 0
	pqOptional        = 1
	pqRepeated        = 2
)

type parquetColumn struct {
	name       string
	typ        int64
	typeLength int64
	optional   bool
}

func tcInt(m map[int16]any, id int16) int64 {
	if v, ok := m[id].(int64); ok {
		return v
	}
	return 0
}
func tcStr(m map[int16]any, id int16) string {
	if v, ok := m[id].([]byte); ok {
		return string(v)
	}
	return ""
}
func tcListField(m map[int16]any, id int16) []any {
	if v, ok := m[id].([]any); ok {
		return v
	}
	return nil
}
func tcStructField(m map[int16]any, id int16) map[int16]any {
	if v, ok := m[id].(map[int16]any); ok {
		return v
	}
	return nil
}

// ReadParquet decodes a flat-schema Parquet file (see coverage matrix
// at top of file) into documents.
func ReadParquet(r io.Reader) ([]Document, error) {
	data, err := io.ReadAll(io.LimitReader(r, 512<<20))
	if err != nil {
		return nil, err
	}
	if len(data) < 12 || string(data[:4]) != "PAR1" || string(data[len(data)-4:]) != "PAR1" {
		return nil, errors.New("parquet: bad magic")
	}
	metaLen := int(binary.LittleEndian.Uint32(data[len(data)-8:]))
	metaStart := len(data) - 8 - metaLen
	if metaStart < 4 {
		return nil, errors.New("parquet: bad footer length")
	}
	rd := &tcReader{buf: data[metaStart : len(data)-8]}
	meta, err := rd.structValue()
	if err != nil {
		return nil, fmt.Errorf("parquet metadata: %w", err)
	}
	schemaEls := tcListField(meta, 2)
	if len(schemaEls) == 0 {
		return nil, errors.New("parquet: empty schema")
	}
	root, _ := schemaEls[0].(map[int16]any)
	numChildren := tcInt(root, 5)
	if int(numChildren) != len(schemaEls)-1 {
		return nil, errors.New("parquet: nested schemas not supported (flat only)")
	}
	var cols []parquetColumn
	for _, el := range schemaEls[1:] {
		m, _ := el.(map[int16]any)
		if tcInt(m, 5) > 0 {
			return nil, errors.New("parquet: nested schemas not supported (flat only)")
		}
		rep := tcInt(m, 3)
		if rep == pqRepeated {
			return nil, errors.New("parquet: repeated fields not supported")
		}
		cols = append(cols, parquetColumn{
			name: tcStr(m, 4), typ: tcInt(m, 1),
			typeLength: tcInt(m, 2), optional: rep == pqOptional,
		})
	}
	var docs []Document
	for _, rgRaw := range tcListField(meta, 4) {
		rg, _ := rgRaw.(map[int16]any)
		numRows := int(tcInt(rg, 3))
		colChunks := tcListField(rg, 1)
		if len(colChunks) != len(cols) {
			return nil, fmt.Errorf("parquet: %d column chunks for %d schema columns", len(colChunks), len(cols))
		}
		colValues := make([][]any, len(cols))
		for ci, chunkRaw := range colChunks {
			chunk, _ := chunkRaw.(map[int16]any)
			md := tcStructField(chunk, 3)
			if md == nil {
				return nil, errors.New("parquet: column chunk without metadata")
			}
			values, err := readParquetColumn(data, cols[ci], md)
			if err != nil {
				return nil, fmt.Errorf("parquet column %q: %w", cols[ci].name, err)
			}
			colValues[ci] = values
		}
		for row := 0; row < numRows; row++ {
			doc := Document{}
			for ci, col := range cols {
				if row < len(colValues[ci]) && colValues[ci][row] != nil {
					doc[col.name] = colValues[ci][row]
				}
			}
			docs = append(docs, doc)
		}
	}
	return docs, nil
}

func readParquetColumn(data []byte, col parquetColumn, md map[int16]any) ([]any, error) {
	codec := tcInt(md, 4)
	numValues := int(tcInt(md, 5))
	totalCompressed := int(tcInt(md, 7))
	offset := int(tcInt(md, 11)) // dictionary_page_offset
	if offset == 0 {
		offset = int(tcInt(md, 9)) // data_page_offset
	}
	end := offset + totalCompressed
	if offset < 0 || end > len(data) {
		return nil, errors.New("column chunk out of bounds")
	}
	var dictionary []any
	var values []any
	pos := offset
	for pos < end && len(values) < numValues {
		rd := &tcReader{buf: data[pos:end]}
		header, err := rd.structValue()
		if err != nil {
			return nil, fmt.Errorf("page header: %w", err)
		}
		pos += rd.pos
		pageType := tcInt(header, 1)
		compressedSize := int(tcInt(header, 3))
		if pos+compressedSize > end {
			return nil, errors.New("page out of bounds")
		}
		pageData := data[pos : pos+compressedSize]
		pos += compressedSize
		decoded, err := decompressParquetPage(pageData, codec)
		if err != nil {
			return nil, err
		}
		switch pageType {
		case 2: // DICTIONARY_PAGE
			dh := tcStructField(header, 7)
			n := int(tcInt(dh, 1))
			dictionary, err = decodePlain(col, decoded, n)
			if err != nil {
				return nil, err
			}
		case 0: // DATA_PAGE v1
			dh := tcStructField(header, 5)
			n := int(tcInt(dh, 1))
			encoding := tcInt(dh, 2)
			pageValues, err := decodeDataPage(col, decoded, n, encoding, dictionary)
			if err != nil {
				return nil, err
			}
			values = append(values, pageValues...)
		default:
			return nil, fmt.Errorf("unsupported page type %d (data page v2 not supported)", pageType)
		}
	}
	if len(values) > numValues {
		values = values[:numValues]
	}
	return values, nil
}

func decompressParquetPage(data []byte, codec int64) ([]byte, error) {
	switch codec {
	case pqUncompressed:
		return data, nil
	case pqSnappy:
		return snappyDecompress(data)
	case pqGzip:
		gr, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return nil, err
		}
		defer gr.Close()
		return io.ReadAll(gr)
	default:
		return nil, fmt.Errorf("unsupported parquet codec %d (uncompressed/snappy/gzip only)", codec)
	}
}

// decodeRLEHybrid decodes RLE/bit-packed hybrid values of given bit
// width. If lengthPrefixed, the first 4 bytes are the total length.
func decodeRLEHybrid(data []byte, bitWidth, count int, lengthPrefixed bool) ([]uint32, int, error) {
	pos := 0
	end := len(data)
	if lengthPrefixed {
		if len(data) < 4 {
			return nil, 0, io.ErrUnexpectedEOF
		}
		end = 4 + int(binary.LittleEndian.Uint32(data))
		if end > len(data) {
			end = len(data)
		}
		pos = 4
	}
	out := make([]uint32, 0, count)
	p := pos
	for len(out) < count && p < end {
		var header uint64
		var shift uint
		for {
			if p >= end {
				return nil, 0, io.ErrUnexpectedEOF
			}
			b := data[p]
			p++
			header |= uint64(b&0x7f) << shift
			if b&0x80 == 0 {
				break
			}
			shift += 7
		}
		if header&1 == 0 { // RLE run
			run := int(header >> 1)
			byteWidth := (bitWidth + 7) / 8
			if p+byteWidth > end {
				return nil, 0, io.ErrUnexpectedEOF
			}
			var v uint32
			for i := 0; i < byteWidth; i++ {
				v |= uint32(data[p+i]) << (8 * i)
			}
			p += byteWidth
			for i := 0; i < run && len(out) < count; i++ {
				out = append(out, v)
			}
		} else { // bit-packed groups of 8
			groups := int(header >> 1)
			total := groups * 8
			bytesNeeded := groups * bitWidth
			if p+bytesNeeded > end {
				return nil, 0, io.ErrUnexpectedEOF
			}
			bitPos := 0
			for i := 0; i < total && len(out) < count; i++ {
				var v uint32
				for b := 0; b < bitWidth; b++ {
					byteIdx := p + (bitPos+b)/8
					bitIdx := uint((bitPos + b) % 8)
					if data[byteIdx]>>bitIdx&1 == 1 {
						v |= 1 << uint(b)
					}
				}
				bitPos += bitWidth
				out = append(out, v)
			}
			p += bytesNeeded
		}
	}
	if lengthPrefixed {
		return out, end, nil
	}
	return out, p, nil
}

func decodeDataPage(col parquetColumn, data []byte, numValues int, encoding int64, dictionary []any) ([]any, error) {
	pos := 0
	var defLevels []uint32
	nonNull := numValues
	if col.optional {
		levels, consumed, err := decodeRLEHybrid(data, 1, numValues, true)
		if err != nil {
			return nil, fmt.Errorf("definition levels: %w", err)
		}
		defLevels = levels
		pos = consumed
		nonNull = 0
		for _, l := range defLevels {
			if l > 0 {
				nonNull++
			}
		}
	}
	var present []any
	var err error
	switch encoding {
	case pqPlain:
		present, err = decodePlain(col, data[pos:], nonNull)
	case pqPlainDictionary, pqRLEDictionary:
		if dictionary == nil {
			return nil, errors.New("dictionary-encoded page without dictionary")
		}
		if pos >= len(data) {
			return nil, io.ErrUnexpectedEOF
		}
		bitWidth := int(data[pos])
		pos++
		indices, _, ierr := decodeRLEHybrid(data[pos:], bitWidth, nonNull, false)
		if ierr != nil {
			return nil, ierr
		}
		for _, idx := range indices {
			if int(idx) >= len(dictionary) {
				return nil, fmt.Errorf("dictionary index %d out of range", idx)
			}
			present = append(present, dictionary[idx])
		}
	default:
		return nil, fmt.Errorf("unsupported parquet encoding %d (plain/dictionary only)", encoding)
	}
	if err != nil {
		return nil, err
	}
	if !col.optional {
		return present, nil
	}
	out := make([]any, 0, numValues)
	pi := 0
	for _, l := range defLevels {
		if l == 0 {
			out = append(out, nil)
		} else {
			out = append(out, present[pi])
			pi++
		}
	}
	return out, nil
}

func decodePlain(col parquetColumn, data []byte, count int) ([]any, error) {
	out := make([]any, 0, count)
	pos := 0
	need := func(n int) error {
		if pos+n > len(data) {
			return io.ErrUnexpectedEOF
		}
		return nil
	}
	for i := 0; i < count; i++ {
		switch col.typ {
		case pqBoolean:
			byteIdx := i / 8
			if byteIdx >= len(data) {
				return nil, io.ErrUnexpectedEOF
			}
			out = append(out, data[byteIdx]>>uint(i%8)&1 == 1)
		case pqInt32:
			if err := need(4); err != nil {
				return nil, err
			}
			out = append(out, int64(int32(binary.LittleEndian.Uint32(data[pos:]))))
			pos += 4
		case pqInt64:
			if err := need(8); err != nil {
				return nil, err
			}
			out = append(out, int64(binary.LittleEndian.Uint64(data[pos:])))
			pos += 8
		case pqFloat:
			if err := need(4); err != nil {
				return nil, err
			}
			out = append(out, float64(math.Float32frombits(binary.LittleEndian.Uint32(data[pos:]))))
			pos += 4
		case pqDouble:
			if err := need(8); err != nil {
				return nil, err
			}
			out = append(out, math.Float64frombits(binary.LittleEndian.Uint64(data[pos:])))
			pos += 8
		case pqByteArray:
			if err := need(4); err != nil {
				return nil, err
			}
			n := int(binary.LittleEndian.Uint32(data[pos:]))
			pos += 4
			if err := need(n); err != nil {
				return nil, err
			}
			out = append(out, string(data[pos:pos+n]))
			pos += n
		case pqFixedLenByteArr:
			n := int(col.typeLength)
			if err := need(n); err != nil {
				return nil, err
			}
			out = append(out, string(data[pos:pos+n]))
			pos += n
		default:
			return nil, fmt.Errorf("unsupported parquet physical type %d", col.typ)
		}
	}
	return out, nil
}

// ParquetField describes one flat column for WriteParquetPlain.
type ParquetField struct {
	Name     string
	Type     string // boolean|int32|int64|float|double|byte_array
	Optional bool
}

func parquetTypeID(name string) (int64, error) {
	switch strings.ToLower(name) {
	case "boolean":
		return pqBoolean, nil
	case "int32":
		return pqInt32, nil
	case "int64":
		return pqInt64, nil
	case "float":
		return pqFloat, nil
	case "double":
		return pqDouble, nil
	case "byte_array", "string":
		return pqByteArray, nil
	default:
		return 0, fmt.Errorf("unsupported parquet field type %q", name)
	}
}

// WriteParquetPlain writes a flat, uncompressed, PLAIN-encoded
// Parquet file (one row group, one data page per column).
func WriteParquetPlain(fields []ParquetField, docs []Document) ([]byte, error) {
	var out bytes.Buffer
	out.WriteString("PAR1")
	type chunkInfo struct {
		offset int64
		size   int64
	}
	chunks := make([]chunkInfo, len(fields))
	for ci, field := range fields {
		typ, err := parquetTypeID(field.Type)
		if err != nil {
			return nil, err
		}
		var page bytes.Buffer
		if field.Optional {
			// Definition levels: RLE run, length-prefixed.
			var levels bytes.Buffer
			// one RLE run header for all rows (values may differ, so
			// emit per-value runs when mixed: simplest correct form)
			runVal := -1
			runLen := 0
			flush := func() {
				if runLen == 0 {
					return
				}
				// unsigned varint header = runLen<<1
				h := uint64(runLen) << 1
				for h >= 0x80 {
					levels.WriteByte(byte(h) | 0x80)
					h >>= 7
				}
				levels.WriteByte(byte(h))
				levels.WriteByte(byte(runVal))
				runLen = 0
			}
			for _, doc := range docs {
				v := 0
				if doc[field.Name] != nil {
					v = 1
				}
				if v == runVal {
					runLen++
				} else {
					flush()
					runVal = v
					runLen = 1
				}
			}
			flush()
			var lenBuf [4]byte
			binary.LittleEndian.PutUint32(lenBuf[:], uint32(levels.Len()))
			page.Write(lenBuf[:])
			page.Write(levels.Bytes())
		}
		// PLAIN values for present rows.
		var boolBits []byte
		boolCount := 0
		for _, doc := range docs {
			v := doc[field.Name]
			if v == nil {
				if !field.Optional {
					return nil, fmt.Errorf("parquet required field %q is null", field.Name)
				}
				continue
			}
			switch typ {
			case pqBoolean:
				if boolCount%8 == 0 {
					boolBits = append(boolBits, 0)
				}
				if b, _ := v.(bool); b {
					boolBits[len(boolBits)-1] |= 1 << uint(boolCount%8)
				}
				boolCount++
			case pqInt32:
				n, err := toInt64Value(v)
				if err != nil {
					return nil, err
				}
				var b [4]byte
				binary.LittleEndian.PutUint32(b[:], uint32(int32(n)))
				page.Write(b[:])
			case pqInt64:
				n, err := toInt64Value(v)
				if err != nil {
					return nil, err
				}
				var b [8]byte
				binary.LittleEndian.PutUint64(b[:], uint64(n))
				page.Write(b[:])
			case pqFloat:
				f, _ := v.(float64)
				var b [4]byte
				binary.LittleEndian.PutUint32(b[:], math.Float32bits(float32(f)))
				page.Write(b[:])
			case pqDouble:
				f, _ := v.(float64)
				var b [8]byte
				binary.LittleEndian.PutUint64(b[:], math.Float64bits(f))
				page.Write(b[:])
			case pqByteArray:
				s := fmt.Sprint(v)
				var b [4]byte
				binary.LittleEndian.PutUint32(b[:], uint32(len(s)))
				page.Write(b[:])
				page.WriteString(s)
			}
		}
		if typ == pqBoolean {
			page.Write(boolBits)
		}
		header := &tcWriter{}
		header.structValue([]tcField{
			{1, tcI32, int64(0)}, // DATA_PAGE
			{2, tcI32, int64(page.Len())},
			{3, tcI32, int64(page.Len())},
			{5, tcStruct, []tcField{
				{1, tcI32, int64(len(docs))},
				{2, tcI32, int64(pqPlain)},
				{3, tcI32, int64(3)}, // RLE def levels
				{4, tcI32, int64(3)}, // RLE rep levels
			}},
		})
		chunks[ci] = chunkInfo{offset: int64(out.Len()), size: int64(header.buf.Len() + page.Len())}
		out.Write(header.buf.Bytes())
		out.Write(page.Bytes())
	}
	// Footer metadata.
	schemaItems := []any{[]tcField{
		{4, tcBinary, []byte("schema")},
		{5, tcI32, int64(len(fields))},
	}}
	for _, field := range fields {
		typ, _ := parquetTypeID(field.Type)
		rep := int64(pqRequired)
		if field.Optional {
			rep = pqOptional
		}
		schemaItems = append(schemaItems, []tcField{
			{1, tcI32, typ},
			{3, tcI32, rep},
			{4, tcBinary, []byte(field.Name)},
		})
	}
	var colItems []any
	for ci, field := range fields {
		typ, _ := parquetTypeID(field.Type)
		colItems = append(colItems, []tcField{
			{3, tcStruct, []tcField{
				{1, tcI32, typ},
				{2, tcList, tcListVal{tcI32, []any{int64(pqPlain), int64(3)}}},
				{3, tcList, tcListVal{tcBinary, []any{[]byte(field.Name)}}},
				{4, tcI32, int64(pqUncompressed)},
				{5, tcI64, int64(len(docs))},
				{6, tcI64, chunks[ci].size},
				{7, tcI64, chunks[ci].size},
				{9, tcI64, chunks[ci].offset},
			}},
		})
	}
	meta := &tcWriter{}
	meta.structValue([]tcField{
		{1, tcI32, int64(1)},
		{2, tcList, tcListVal{tcStruct, schemaItems}},
		{3, tcI64, int64(len(docs))},
		{4, tcList, tcListVal{tcStruct, []any{[]tcField{
			{1, tcList, tcListVal{tcStruct, colItems}},
			{2, tcI64, int64(out.Len())},
			{3, tcI64, int64(len(docs))},
		}}}},
		{6, tcBinary, []byte("lookupx parquet writer")},
	})
	out.Write(meta.buf.Bytes())
	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(meta.buf.Len()))
	out.Write(lenBuf[:])
	out.WriteString("PAR1")
	return out.Bytes(), nil
}

// IngestParquet reads a Parquet file and upserts rows by idField.
func IngestParquet(ix *Index, r io.Reader, idField string) (int, error) {
	docs, err := ReadParquet(r)
	if err != nil {
		return 0, err
	}
	return upsertDocsByField(ix, docs, idField)
}
