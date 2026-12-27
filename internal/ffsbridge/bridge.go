package ffsbridge

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

const (
	// FFS fixed 64 MiB logical chunk slot size (matches FFS/docs/metadata_schema.md).
	LogicalSlotSize uint64 = 64 << 20
	RootIno         uint64 = 1
)

// FosBlobExtent mirrors fos/internal/meta.BlobExtent.
type FosBlobExtent struct {
	BlobID    string `json:"blob_id"`
	ClusterID string `json:"cluster_id,omitempty"`
	PoolID    string `json:"pool_id,omitempty"`
	Offset    int64  `json:"offset"`
	Length    int64  `json:"length"`
	ETag      string `json:"etag,omitempty"`
	Packed    bool   `json:"packed,omitempty"`
}

// FosObjectMeta mirrors fos/internal/meta.ObjectMeta.
type FosObjectMeta struct {
	Bucket       string          `json:"bucket"`
	Key          string          `json:"key"`
	VersionID    string          `json:"version_id,omitempty"`
	Size         int64           `json:"size"`
	ETag         string          `json:"etag"`
	ContentType  string          `json:"content_type"`
	StorageClass string          `json:"storage_class,omitempty"`
	Extents      []FosBlobExtent `json:"extents"`
	LastModified string          `json:"last_modified"`
}

// FFSInode mirrors FFS proto/ffs_meta.proto InodeAttrPB (stored in ino:<be64(ino)>/attr).
type FFSInode struct {
	Ino          uint64 `json:"ino"`
	FileType     string `json:"file_type"` // "REGULAR" | "DIRECTORY"
	Mode         uint32 `json:"mode"`
	Nlink        uint32 `json:"nlink"`
	Size         uint64 `json:"size"`
	ParentIno    uint64 `json:"parent_ino"`
	Immutable    bool   `json:"immutable"`
	MtimeNS      uint64 `json:"mtime_ns"`
	SourceBucket string `json:"source_bucket,omitempty"`
	SourceKey    string `json:"source_key,omitempty"`
}

// FFSDentry mirrors FFS proto/ffs_meta.proto DentryPB (stored in dir:<be64(dir)>:00000000/d/<name>).
type FFSDentry struct {
	ChildIno uint64 `json:"child_ino"`
	FileType string `json:"file_type"`
}

// FFSExtent mirrors FFS proto/ffs_meta.proto ExtentPB (stored in ino:<be64(ino)>/ext/<be64(slot)>/<be64(gen)>).
// Every extent strictly stays inside a single 64 MiB logical slot and points directly
// to an immutable FStore Frozen Chunk (zero data copy).
type FFSExtent struct {
	FileOffset      uint64 `json:"file_offset"`
	Length          uint64 `json:"length"`
	CommitGen       uint64 `json:"commit_gen"`
	ChunkID         string `json:"chunk_id"` // 32-char lowercase hex FStore 128-bit Chunk ID
	ChunkOffset     uint64 `json:"chunk_offset"`
	BlobSeqID       uint64 `json:"blob_seq_id"`
	Tier            string `json:"tier"` // "hot" | "cold"
	State           string `json:"state"`
	Packed          bool   `json:"packed,omitempty"`
	IsHole          bool   `json:"is_hole,omitempty"`
	LogicalChunkIdx uint64 `json:"logical_chunk_idx"`
}

type BridgeStats struct {
	ProjectedFiles       uint64 `json:"projected_files"`
	ExportedObjects      uint64 `json:"exported_objects"`
	ZeroCopyBytesMapped  uint64 `json:"zero_copy_bytes_mapped"`
	DataBytesCopied      uint64 `json:"data_bytes_copied"` // Always 0!
	ZeroCopyReadsServed  uint64 `json:"zero_copy_reads_served"`
	ZeroCopyBytesRead    uint64 `json:"zero_copy_bytes_read"`
}

type cachedFileMeta struct {
	ino     FFSInode
	extents []FFSExtent
}

// Bridge implements a zero-copy dual-protocol metadata & read view between
// fos (S3 Object Storage) and FFS (POSIX Parallel File System) sharing the same FStore backend.
type Bridge struct {
	backend storage.Backend
	fosMeta storage.Group // reads/writes fos metadata if sharing the same backend

	mu                  sync.Mutex
	cacheMu             sync.RWMutex
	fileCache           map[string]cachedFileMeta // immutable path -> (inode, sorted extents)
	cacheMax            int
	nextIno             atomic.Uint64
	reqSeq              atomic.Uint64
	projectedFiles      atomic.Uint64
	exportedObjects     atomic.Uint64
	zeroCopyBytesMapped atomic.Uint64
	zeroCopyReads       atomic.Uint64
	zeroCopyBytesRead   atomic.Uint64
	cacheHits           atomic.Uint64
}

func New(backend storage.Backend) *Bridge {
	b := &Bridge{
		backend:   backend,
		fosMeta:   backend.Group([]byte("fos-v1")),
		fileCache: make(map[string]cachedFileMeta),
		cacheMax:  4096,
	}
	b.nextIno.Store(100)
	return b
}

func be64(v uint64) string { return fmt.Sprintf("%016x", v) }
func be32(v uint32) string { return fmt.Sprintf("%08x", v) }

func (b *Bridge) inoGroup(ino uint64) storage.Group {
	return b.backend.Group([]byte("ino:" + be64(ino)))
}

func (b *Bridge) dirGroup(dirIno uint64) storage.Group {
	return b.backend.Group([]byte("dir:" + be64(dirIno) + ":" + be32(0)))
}

func (b *Bridge) nextReq(op string) string {
	return fmt.Sprintf("bridge-%s-%d-%d", op, time.Now().UnixNano(), b.reqSeq.Add(1))
}

// EnsureRoot initializes FFS root inode 1 if absent.
func (b *Bridge) EnsureRoot(ctx context.Context) error {
	_, ok, err := b.inoGroup(RootIno).Get(ctx, []byte("attr"))
	if err != nil {
		return err
	}
	if ok {
		return nil
	}
	root := FFSInode{
		Ino:       RootIno,
		FileType:  "DIRECTORY",
		Mode:      0o555,
		Nlink:     2,
		ParentIno: RootIno,
		Immutable: true,
		MtimeNS:   uint64(time.Now().UnixNano()),
	}
	raw, _ := json.Marshal(root)
	_, err = b.inoGroup(RootIno).Write(ctx, b.nextReq("root"), []storage.Mutation{
		{Key: []byte("attr"), Value: raw},
	})
	return err
}

func (b *Bridge) ensureDirPath(ctx context.Context, parts []string) (uint64, error) {
	if err := b.EnsureRoot(ctx); err != nil {
		return 0, err
	}
	cur := RootIno
	for _, seg := range parts {
		if seg == "" {
			continue
		}
		dg := b.dirGroup(cur)
		raw, ok, err := dg.Get(ctx, []byte("d/"+seg))
		if err != nil {
			return 0, err
		}
		if ok {
			var de FFSDentry
			if err := json.Unmarshal(raw, &de); err != nil {
				return 0, err
			}
			cur = de.ChildIno
			continue
		}
		childIno := b.nextIno.Add(1)
		ino := FFSInode{
			Ino:       childIno,
			FileType:  "DIRECTORY",
			Mode:      0o555,
			Nlink:     2,
			ParentIno: cur,
			Immutable: true,
			MtimeNS:   uint64(time.Now().UnixNano()),
		}
		inoRaw, _ := json.Marshal(ino)
		if _, err := b.inoGroup(childIno).Write(ctx, b.nextReq("mkdir-ino"), []storage.Mutation{
			{Key: []byte("attr"), Value: inoRaw},
		}); err != nil {
			return 0, err
		}
		deRaw, _ := json.Marshal(FFSDentry{ChildIno: childIno, FileType: "DIRECTORY"})
		if _, err := dg.Write(ctx, b.nextReq("mkdir-de"), []storage.Mutation{
			{Key: []byte("d/" + seg), Value: deRaw},
		}); err != nil {
			return 0, err
		}
		cur = childIno
	}
	return cur, nil
}

// ProjectObjectToFFS maps a fos ObjectMeta into an immutable FFS POSIX file under
// /<mountPrefix>/<object.Key> with ZERO data copy, resolving each fos BlobExtent
// directly to FStore 128-bit Frozen Chunk IDs split along FFS 64 MiB logical slots.
func (b *Bridge) ProjectObjectToFFS(ctx context.Context, mountPrefix string, obj FosObjectMeta) (FFSInode, []FFSExtent, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	cleanKey := strings.TrimPrefix(path.Clean("/"+obj.Key), "/")
	fullPath := strings.TrimPrefix(path.Clean("/"+mountPrefix+"/"+cleanKey), "/")
	parts := strings.Split(fullPath, "/")
	if len(parts) == 0 || parts[len(parts)-1] == "" {
		return FFSInode{}, nil, errors.New("invalid object key path")
	}
	parentIno, err := b.ensureDirPath(ctx, parts[:len(parts)-1])
	if err != nil {
		return FFSInode{}, nil, err
	}
	fileName := parts[len(parts)-1]

	// Resolve each fos BlobExtent -> exact FStore Chunk segments without reading data!
	var ffsExtents []FFSExtent
	var fileOff uint64
	var gen uint64

	for _, ext := range obj.Extents {
		seqID, err := strconv.ParseUint(ext.BlobID, 10, 64)
		if err != nil {
			return FFSInode{}, nil, fmt.Errorf("invalid blob_id %q: %w", ext.BlobID, err)
		}
		tier := storage.TierHot
		if strings.EqualFold(obj.StorageClass, "GLACIER_EC") && b.backend.HasColdTier() {
			tier = storage.TierCold
		}
		chunks, err := b.backend.ListBlobChunks(ctx, tier, seqID)
		if err != nil {
			return FFSInode{}, nil, fmt.Errorf("list blob %d chunks: %w", seqID, err)
		}

		// Map [ext.Offset, ext.Offset+ext.Length) across the Blob's physical Chunks.
		reqStart := uint64(ext.Offset)
		reqEnd := uint64(ext.Offset + ext.Length)
		var blobPos uint64
		for _, ch := range chunks {
			cStart := blobPos
			cEnd := blobPos + ch.Length
			blobPos = cEnd
			if cEnd <= reqStart || cStart >= reqEnd {
				continue
			}
			cOff := uint64(0)
			if reqStart > cStart {
				cOff = reqStart - cStart
			}
			cTakeEnd := ch.Length
			if reqEnd < cEnd {
				cTakeEnd = reqEnd - cStart
			}
			rem := cTakeEnd - cOff
			chunkIDStr := normalizeChunkID(ch.ID)

			// Split across FFS 64 MiB logical slot boundaries so no Extent crosses a slot!
			for rem > 0 {
				slotIdx := fileOff / LogicalSlotSize
				slotEnd := (slotIdx + 1) * LogicalSlotSize
				take := rem
				if fileOff+take > slotEnd {
					take = slotEnd - fileOff
				}
				gen++
				ffsExtents = append(ffsExtents, FFSExtent{
					FileOffset:      fileOff,
					Length:          take,
					CommitGen:       gen,
					ChunkID:         chunkIDStr,
					ChunkOffset:     cOff,
					BlobSeqID:       seqID,
					Tier:            string(tier),
					State:           "FROZEN",
					Packed:          ext.Packed,
					LogicalChunkIdx: slotIdx,
				})
				fileOff += take
				cOff += take
				rem -= take
			}
		}
	}

	ino := b.nextIno.Add(1)
	attr := FFSInode{
		Ino:          ino,
		FileType:     "REGULAR",
		Mode:         0o444,
		Nlink:        1,
		Size:         fileOff,
		ParentIno:    parentIno,
		Immutable:    true,
		MtimeNS:      uint64(time.Now().UnixNano()),
		SourceBucket: obj.Bucket,
		SourceKey:    obj.Key,
	}
	attrRaw, _ := json.Marshal(attr)
	muts := make([]storage.Mutation, 0, 1+len(ffsExtents))
	muts = append(muts, storage.Mutation{Key: []byte("attr"), Value: attrRaw})
	for _, ex := range ffsExtents {
		exRaw, _ := json.Marshal(ex)
		exKey := fmt.Sprintf("ext/%s/%s", be64(ex.LogicalChunkIdx), be64(ex.CommitGen))
		muts = append(muts, storage.Mutation{Key: []byte(exKey), Value: exRaw})
	}
	if _, err := b.inoGroup(ino).Write(ctx, b.nextReq("proj-ino"), muts); err != nil {
		return FFSInode{}, nil, err
	}
	deRaw, _ := json.Marshal(FFSDentry{ChildIno: ino, FileType: "REGULAR"})
	if _, err := b.dirGroup(parentIno).Write(ctx, b.nextReq("proj-de"), []storage.Mutation{
		{Key: []byte("d/" + fileName), Value: deRaw},
	}); err != nil {
		return FFSInode{}, nil, err
	}

	b.projectedFiles.Add(1)
	b.zeroCopyBytesMapped.Add(fileOff)
	b.putFileCache("/"+fullPath, attr, ffsExtents)
	return attr, ffsExtents, nil
}

func (b *Bridge) putFileCache(cleanPath string, ino FFSInode, extents []FFSExtent) {
	if !ino.Immutable {
		return
	}
	cp := append([]FFSExtent(nil), extents...)
	sort.Slice(cp, func(i, j int) bool { return cp[i].CommitGen < cp[j].CommitGen })
	b.cacheMu.Lock()
	if len(b.fileCache) >= b.cacheMax {
		clear(b.fileCache)
	}
	b.fileCache[cleanPath] = cachedFileMeta{ino: ino, extents: cp}
	b.cacheMu.Unlock()
}

func (b *Bridge) getFileCache(cleanPath string) (cachedFileMeta, bool) {
	b.cacheMu.RLock()
	v, ok := b.fileCache[cleanPath]
	b.cacheMu.RUnlock()
	if ok {
		b.cacheHits.Add(1)
	}
	return v, ok
}

func normalizeChunkID(raw []byte) string {
	if len(raw) == 16 {
		return hex.EncodeToString(raw)
	}
	return string(raw)
}

func (b *Bridge) ResolvePath(ctx context.Context, ffsPath string) (FFSInode, error) {
	clean := strings.Trim(path.Clean("/"+ffsPath), "/")
	cur := RootIno
	if clean != "" {
		for _, seg := range strings.Split(clean, "/") {
			raw, ok, err := b.dirGroup(cur).Get(ctx, []byte("d/"+seg))
			if err != nil {
				return FFSInode{}, err
			}
			if !ok {
				return FFSInode{}, storage.ErrNotFound
			}
			var de FFSDentry
			if err := json.Unmarshal(raw, &de); err != nil {
				return FFSInode{}, err
			}
			cur = de.ChildIno
		}
	}
	raw, ok, err := b.inoGroup(cur).Get(ctx, []byte("attr"))
	if err != nil {
		return FFSInode{}, err
	}
	if !ok {
		return FFSInode{}, storage.ErrNotFound
	}
	var ino FFSInode
	if err := json.Unmarshal(raw, &ino); err != nil {
		return FFSInode{}, err
	}
	return ino, nil
}

func (b *Bridge) ListDir(ctx context.Context, ffsPath string) ([]string, error) {
	ino, err := b.ResolvePath(ctx, ffsPath)
	if err != nil {
		return nil, err
	}
	if ino.FileType != "DIRECTORY" {
		return nil, errors.New("not a directory")
	}
	rows, err := b.dirGroup(ino.Ino).Scan(ctx, storage.ScanOptions{Prefix: []byte("d/"), Limit: 1000})
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, strings.TrimPrefix(string(r.Key), "d/"))
	}
	sort.Strings(out)
	return out, nil
}

// ReadFileZeroCopy reads [offset, offset+length) directly from FStore Frozen Chunks
// using the projected FFS Extent metadata (no intermediate copy or gateway hop).
func (b *Bridge) ReadFileZeroCopy(ctx context.Context, ffsPath string, offset, length uint64) ([]byte, error) {
	cleanPath := path.Clean("/" + ffsPath)
	var ino FFSInode
	var extents []FFSExtent

	if cached, ok := b.getFileCache(cleanPath); ok {
		ino = cached.ino
		extents = cached.extents
	} else {
		var err error
		ino, err = b.ResolvePath(ctx, cleanPath)
		if err != nil {
			return nil, err
		}
		if ino.FileType != "REGULAR" {
			return nil, errors.New("not a regular file")
		}
		rows, err := b.inoGroup(ino.Ino).Scan(ctx, storage.ScanOptions{Prefix: []byte("ext/"), Limit: 1024})
		if err != nil {
			return nil, err
		}
		extents = make([]FFSExtent, 0, len(rows))
		for _, r := range rows {
			var ex FFSExtent
			if json.Unmarshal(r.Value, &ex) == nil {
				extents = append(extents, ex)
			}
		}
		sort.Slice(extents, func(i, j int) bool {
			return extents[i].CommitGen < extents[j].CommitGen
		})
		b.putFileCache(cleanPath, ino, extents)
	}
	if offset >= ino.Size {
		return []byte{}, nil
	}
	if length == 0 || offset+length > ino.Size {
		length = ino.Size - offset
	}

	buf := make([]byte, length)
	reqEnd := offset + length
	for _, ex := range extents {
		exStart := ex.FileOffset
		exEnd := ex.FileOffset + ex.Length
		if exEnd <= offset || exStart >= reqEnd {
			continue
		}
		ovStart := exStart
		if offset > ovStart {
			ovStart = offset
		}
		ovEnd := exEnd
		if reqEnd < ovEnd {
			ovEnd = reqEnd
		}
		n := ovEnd - ovStart
		dstStart := ovStart - offset
		if ex.IsHole {
			clear(buf[dstStart : dstStart+n])
			continue
		}
		tier := storage.Tier(ex.Tier)
		if tier == "" {
			tier = storage.TierHot
		}
		cOff := ex.ChunkOffset + (ovStart - exStart)
		data, err := b.backend.ReadChunk(ctx, tier, []byte(ex.ChunkID), cOff, n)
		if err != nil {
			// Fallback to raw 16-byte binary chunk ID if hex decoded.
			if rawID, derr := hex.DecodeString(ex.ChunkID); derr == nil {
				data, err = b.backend.ReadChunk(ctx, tier, rawID, cOff, n)
			}
		}
		if err != nil {
			return nil, fmt.Errorf("read chunk %s: %w", ex.ChunkID, err)
		}
		copy(buf[dstStart:dstStart+uint64(len(data))], data)
	}
	b.zeroCopyReads.Add(1)
	b.zeroCopyBytesRead.Add(uint64(len(buf)))
	return buf, nil
}

// ExportFFSToFosObject reverses the projection: converts an FFS file's extents into
// a fos ObjectMeta referencing the exact same FStore Blob IDs with zero data copying.
func (b *Bridge) ExportFFSToFosObject(ctx context.Context, ffsPath, destBucket, destKey string) (FosObjectMeta, error) {
	ino, err := b.ResolvePath(ctx, ffsPath)
	if err != nil {
		return FosObjectMeta{}, err
	}
	if ino.FileType != "REGULAR" {
		return FosObjectMeta{}, errors.New("can only export regular files")
	}
	rows, err := b.inoGroup(ino.Ino).Scan(ctx, storage.ScanOptions{Prefix: []byte("ext/"), Limit: 1024})
	if err != nil {
		return FosObjectMeta{}, err
	}
	extents := make([]FFSExtent, 0, len(rows))
	for _, r := range rows {
		var ex FFSExtent
		if json.Unmarshal(r.Value, &ex) == nil && !ex.IsHole {
			extents = append(extents, ex)
		}
	}
	sort.Slice(extents, func(i, j int) bool {
		if extents[i].FileOffset != extents[j].FileOffset {
			return extents[i].FileOffset < extents[j].FileOffset
		}
		return extents[i].CommitGen < extents[j].CommitGen
	})

	fosExts := make([]FosBlobExtent, 0, len(extents))
	storageClass := "STANDARD"
	for _, ex := range extents {
		if ex.Tier == string(storage.TierCold) {
			storageClass = "GLACIER_EC"
		}
		// Compute logical offset within the Blob by summing prior chunk lengths if multi-chunk.
		blobOff := ex.ChunkOffset
		if chunks, cerr := b.backend.ListBlobChunks(ctx, storage.Tier(ex.Tier), ex.BlobSeqID); cerr == nil {
			var acc uint64
			for _, ch := range chunks {
				if normalizeChunkID(ch.ID) == ex.ChunkID {
					blobOff = acc + ex.ChunkOffset
					break
				}
				acc += ch.Length
			}
		}
		fosExts = append(fosExts, FosBlobExtent{
			BlobID: strconv.FormatUint(ex.BlobSeqID, 10),
			Offset: int64(blobOff),
			Length: int64(ex.Length),
			Packed: ex.Packed,
		})
	}
	obj := FosObjectMeta{
		Bucket:       destBucket,
		Key:          destKey,
		Size:         int64(ino.Size),
		ETag:         fmt.Sprintf("ffs-zc-%d", ino.Ino),
		ContentType:  "application/octet-stream",
		StorageClass: storageClass,
		Extents:      fosExts,
		LastModified: time.Now().UTC().Format(time.RFC3339),
	}
	b.exportedObjects.Add(1)
	b.zeroCopyBytesMapped.Add(ino.Size)
	return obj, nil
}

func (b *Bridge) Stats() BridgeStats {
	return BridgeStats{
		ProjectedFiles:      b.projectedFiles.Load(),
		ExportedObjects:     b.exportedObjects.Load(),
		ZeroCopyBytesMapped: b.zeroCopyBytesMapped.Load(),
		DataBytesCopied:     0,
		ZeroCopyReadsServed: b.zeroCopyReads.Load(),
		ZeroCopyBytesRead:   b.zeroCopyBytesRead.Load(),
	}
}

func (b *Bridge) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok","service":"fos-ffs-bridge"}`))
	})
	mux.HandleFunc("GET /v1/stats", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(b.Stats())
	})
	mux.HandleFunc("POST /v1/project/fos-to-ffs", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			MountPrefix string        `json:"mount_prefix"`
			Object      FosObjectMeta `json:"object"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		ino, exts, err := b.ProjectObjectToFFS(r.Context(), req.MountPrefix, req.Object)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"inode": ino, "extents": exts})
	})
	mux.HandleFunc("POST /v1/export/ffs-to-fos", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			FFSPath    string `json:"ffs_path"`
			DestBucket string `json:"dest_bucket"`
			DestKey    string `json:"dest_key"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		obj, err := b.ExportFFSToFosObject(r.Context(), req.FFSPath, req.DestBucket, req.DestKey)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(obj)
	})
	mux.HandleFunc("GET /v1/ffs/ls", func(w http.ResponseWriter, r *http.Request) {
		entries, err := b.ListDir(r.Context(), r.URL.Query().Get("path"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"entries": entries})
	})
	mux.HandleFunc("GET /v1/ffs/read", func(w http.ResponseWriter, r *http.Request) {
		off, _ := strconv.ParseUint(r.URL.Query().Get("offset"), 10, 64)
		length, _ := strconv.ParseUint(r.URL.Query().Get("length"), 10, 64)
		data, err := b.ReadFileZeroCopy(r.Context(), r.URL.Query().Get("path"), off, length)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(data)
	})
	return mux
}
