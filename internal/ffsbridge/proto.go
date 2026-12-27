package ffsbridge

import (
	"encoding/binary"
	"encoding/json"
	"errors"
)

// MetaFormat selects how FFS metadata values are encoded in FStore FMeta KV.
// FormatProtobuf produces exact wire-compatible ffsys.meta.v1.{InodeAttrPB,DentryPB,ExtentPB}
// payloads matching FFS/proto/ffs_meta.proto; decoders auto-detect JSON vs Protobuf.
type MetaFormat string

const (
	FormatProtobuf MetaFormat = "protobuf"
	FormatJSON     MetaFormat = "json"
)

// Proto3 wire types
const (
	wireVarint  = 0
	wireFixed64 = 1
	wireBytes   = 2
	wireFixed32 = 5
)

func pbAppendTag(b []byte, field uint64, wire uint64) []byte {
	return binary.AppendUvarint(b, (field<<3)|wire)
}

func pbAppendVarint(b []byte, field uint64, v uint64) []byte {
	if v == 0 {
		return b
	}
	b = pbAppendTag(b, field, wireVarint)
	return binary.AppendUvarint(b, v)
}

func pbAppendBool(b []byte, field uint64, v bool) []byte {
	if !v {
		return b
	}
	b = pbAppendTag(b, field, wireVarint)
	return append(b, 1)
}

func pbAppendString(b []byte, field uint64, s string) []byte {
	if s == "" {
		return b
	}
	b = pbAppendTag(b, field, wireBytes)
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func pbSkipField(raw []byte, wire uint64) (int, error) {
	switch wire {
	case wireVarint:
		_, n := binary.Uvarint(raw)
		if n <= 0 {
			return 0, errors.New("ffsbridge: invalid protobuf varint")
		}
		return n, nil
	case wireFixed64:
		if len(raw) < 8 {
			return 0, errors.New("ffsbridge: truncated fixed64")
		}
		return 8, nil
	case wireBytes:
		l, n := binary.Uvarint(raw)
		if n <= 0 || int(l) > len(raw)-n {
			return 0, errors.New("ffsbridge: truncated length-delimited field")
		}
		return n + int(l), nil
	case wireFixed32:
		if len(raw) < 4 {
			return 0, errors.New("ffsbridge: truncated fixed32")
		}
		return 4, nil
	default:
		return 0, errors.New("ffsbridge: unknown protobuf wire type")
	}
}

func fileTypeToPB(ft string) uint64 {
	switch ft {
	case "REGULAR":
		return 1
	case "DIRECTORY":
		return 2
	case "SYMLINK":
		return 3
	default:
		return 0
	}
}

func fileTypeFromPB(v uint64) string {
	switch v {
	case 1:
		return "REGULAR"
	case 2:
		return "DIRECTORY"
	case 3:
		return "SYMLINK"
	default:
		return "UNSPECIFIED"
	}
}

func chunkStateToPB(st string) uint64 {
	switch st {
	case "FROZEN":
		return 1
	case "SEALED":
		return 2
	default:
		return 0
	}
}

func chunkStateFromPB(v uint64) string {
	switch v {
	case 1:
		return "FROZEN"
	case 2:
		return "SEALED"
	default:
		return "OPEN"
	}
}

// MarshalInodePB encodes FFSInode using exact ffsys.meta.v1.InodeAttrPB field numbers.
func MarshalInodePB(in FFSInode) []byte {
	var b []byte
	b = pbAppendVarint(b, 1, in.Ino)
	b = pbAppendVarint(b, 2, fileTypeToPB(in.FileType))
	b = pbAppendVarint(b, 3, uint64(in.Mode))
	b = pbAppendVarint(b, 6, uint64(in.Nlink))
	b = pbAppendVarint(b, 7, in.Size)
	b = pbAppendVarint(b, 10, in.MtimeNS)
	b = pbAppendVarint(b, 11, in.MtimeNS)
	layout := uint64(2) // LAYOUT_EXTENT_TREE
	if in.Inline {
		layout = 0 // LAYOUT_INLINE
	}
	b = pbAppendVarint(b, 13, layout)
	b = pbAppendBool(b, 15, in.Immutable)
	if in.DirShardCount > 1 {
		b = pbAppendVarint(b, 21, uint64(in.DirShardCount))
	}
	b = pbAppendVarint(b, 24, in.ParentIno)
	// Extension fields 101/102 carry optional S3 lineage (safely ignored by standard FFS clients).
	b = pbAppendString(b, 101, in.SourceBucket)
	b = pbAppendString(b, 102, in.SourceKey)
	return b
}

// UnmarshalInode auto-detects JSON vs ffsys.meta.v1.InodeAttrPB protobuf wire bytes.
func UnmarshalInode(raw []byte) (FFSInode, error) {
	if len(raw) > 0 && raw[0] == '{' {
		var in FFSInode
		err := json.Unmarshal(raw, &in)
		return in, err
	}
	var in FFSInode
	pos := 0
	for pos < len(raw) {
		tag, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return in, errors.New("ffsbridge: bad inode pb tag")
		}
		pos += n
		field, wire := tag>>3, tag&7
		switch field {
		case 1:
			v, vn := binary.Uvarint(raw[pos:])
			in.Ino = v
			pos += vn
		case 2:
			v, vn := binary.Uvarint(raw[pos:])
			in.FileType = fileTypeFromPB(v)
			pos += vn
		case 3:
			v, vn := binary.Uvarint(raw[pos:])
			in.Mode = uint32(v)
			pos += vn
		case 6:
			v, vn := binary.Uvarint(raw[pos:])
			in.Nlink = uint32(v)
			pos += vn
		case 7:
			v, vn := binary.Uvarint(raw[pos:])
			in.Size = v
			pos += vn
		case 10:
			v, vn := binary.Uvarint(raw[pos:])
			in.MtimeNS = v
			pos += vn
		case 13:
			v, vn := binary.Uvarint(raw[pos:])
			in.Inline = (v == 0)
			pos += vn
		case 15:
			v, vn := binary.Uvarint(raw[pos:])
			in.Immutable = v != 0
			pos += vn
		case 21:
			v, vn := binary.Uvarint(raw[pos:])
			in.DirShardCount = uint32(v)
			pos += vn
		case 24:
			v, vn := binary.Uvarint(raw[pos:])
			in.ParentIno = v
			pos += vn
		case 101:
			l, vn := binary.Uvarint(raw[pos:])
			pos += vn
			in.SourceBucket = string(raw[pos : pos+int(l)])
			pos += int(l)
		case 102:
			l, vn := binary.Uvarint(raw[pos:])
			pos += vn
			in.SourceKey = string(raw[pos : pos+int(l)])
			pos += int(l)
		default:
			skip, err := pbSkipField(raw[pos:], wire)
			if err != nil {
				return in, err
			}
			pos += skip
		}
	}
	return in, nil
}

// MarshalDentryPB encodes FFSDentry using exact ffsys.meta.v1.DentryPB field numbers.
func MarshalDentryPB(d FFSDentry) []byte {
	var b []byte
	b = pbAppendVarint(b, 1, d.ChildIno)
	b = pbAppendVarint(b, 2, fileTypeToPB(d.FileType))
	return b
}

// UnmarshalDentry auto-detects JSON vs ffsys.meta.v1.DentryPB protobuf wire bytes.
func UnmarshalDentry(raw []byte) (FFSDentry, error) {
	if len(raw) > 0 && raw[0] == '{' {
		var d FFSDentry
		err := json.Unmarshal(raw, &d)
		return d, err
	}
	var d FFSDentry
	pos := 0
	for pos < len(raw) {
		tag, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return d, errors.New("ffsbridge: bad dentry pb tag")
		}
		pos += n
		field, wire := tag>>3, tag&7
		switch field {
		case 1:
			v, vn := binary.Uvarint(raw[pos:])
			d.ChildIno = v
			pos += vn
		case 2:
			v, vn := binary.Uvarint(raw[pos:])
			d.FileType = fileTypeFromPB(v)
			pos += vn
		default:
			skip, err := pbSkipField(raw[pos:], wire)
			if err != nil {
				return d, err
			}
			pos += skip
		}
	}
	return d, nil
}

// MarshalExtentPB encodes FFSExtent using exact ffsys.meta.v1.ExtentPB field numbers.
func MarshalExtentPB(ex FFSExtent) []byte {
	var b []byte
	b = pbAppendVarint(b, 1, ex.FileOffset)
	b = pbAppendVarint(b, 2, ex.Length)
	b = pbAppendVarint(b, 3, ex.CommitGen)
	b = pbAppendString(b, 4, ex.ChunkID)
	b = pbAppendVarint(b, 5, ex.ChunkOffset)
	b = pbAppendVarint(b, 6, ex.BlobSeqID)
	spaceID := uint64(1)
	if ex.Tier == "cold" {
		spaceID = 2
	}
	b = pbAppendVarint(b, 7, spaceID)
	b = pbAppendVarint(b, 8, chunkStateToPB(ex.State))
	b = pbAppendBool(b, 10, ex.Packed)
	b = pbAppendBool(b, 11, ex.IsHole)
	b = pbAppendVarint(b, 12, ex.LogicalChunkIdx)
	return b
}

// UnmarshalExtent auto-detects JSON vs ffsys.meta.v1.ExtentPB protobuf wire bytes.
func UnmarshalExtent(raw []byte) (FFSExtent, error) {
	if len(raw) > 0 && raw[0] == '{' {
		var ex FFSExtent
		err := json.Unmarshal(raw, &ex)
		return ex, err
	}
	var ex FFSExtent
	ex.Tier = "hot"
	pos := 0
	for pos < len(raw) {
		tag, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return ex, errors.New("ffsbridge: bad extent pb tag")
		}
		pos += n
		field, wire := tag>>3, tag&7
		switch field {
		case 1:
			v, vn := binary.Uvarint(raw[pos:])
			ex.FileOffset = v
			pos += vn
		case 2:
			v, vn := binary.Uvarint(raw[pos:])
			ex.Length = v
			pos += vn
		case 3:
			v, vn := binary.Uvarint(raw[pos:])
			ex.CommitGen = v
			pos += vn
		case 4:
			l, vn := binary.Uvarint(raw[pos:])
			pos += vn
			ex.ChunkID = string(raw[pos : pos+int(l)])
			pos += int(l)
		case 5:
			v, vn := binary.Uvarint(raw[pos:])
			ex.ChunkOffset = v
			pos += vn
		case 6:
			v, vn := binary.Uvarint(raw[pos:])
			ex.BlobSeqID = v
			pos += vn
		case 7:
			v, vn := binary.Uvarint(raw[pos:])
			if v == 2 {
				ex.Tier = "cold"
			} else {
				ex.Tier = "hot"
			}
			pos += vn
		case 8:
			v, vn := binary.Uvarint(raw[pos:])
			ex.State = chunkStateFromPB(v)
			pos += vn
		case 10:
			v, vn := binary.Uvarint(raw[pos:])
			ex.Packed = v != 0
			pos += vn
		case 11:
			v, vn := binary.Uvarint(raw[pos:])
			ex.IsHole = v != 0
			pos += vn
		case 12:
			v, vn := binary.Uvarint(raw[pos:])
			ex.LogicalChunkIdx = v
			pos += vn
		default:
			skip, err := pbSkipField(raw[pos:], wire)
			if err != nil {
				return ex, err
			}
			pos += skip
		}
	}
	return ex, nil
}
