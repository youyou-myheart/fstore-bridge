package ffsbridge

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/youyou-myheart/fstore-rsm/pkg/httpx"
	"github.com/youyou-myheart/fstore-rsm/pkg/lru"
	"github.com/youyou-myheart/fstore-rsm/pkg/storage"
)

const (
	// FFS fixed 64 MiB logical chunk slot size (matches FFS/docs/metadata_schema.md).
	LogicalSlotSize uint64 = 64 << 20
	RootIno         uint64 = 1
	inoRangeSize    uint64 = 1024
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
	Ino           uint64 `json:"ino"`
	FileType      string `json:"file_type"` // "REGULAR" | "DIRECTORY"
	Mode          uint32 `json:"mode"`
	Nlink         uint32 `json:"nlink"`
	Size          uint64 `json:"size"`
	ParentIno     uint64 `json:"parent_ino"`
	Immutable     bool   `json:"immutable"`
	Inline        bool   `json:"inline,omitempty"`          // LAYOUT_INLINE small file (<= 4 KiB in ino:<ino>/inline)
	DirShardCount uint32 `json:"dir_shard_count,omitempty"` // Directory sharding count (default 1)
	MtimeNS       uint64 `json:"mtime_ns"`
	SourceBucket  string `json:"source_bucket,omitempty"`
	SourceKey     string `json:"source_key,omitempty"`
}

// FFSDentry mirrors FFS proto/ffs_meta.proto DentryPB (stored in dir:<be64(dir)>:00000000/d/<name>).
type FFSDentry struct {
	ChildIno uint64 `json:"child_ino"`
	FileType string `json:"file_type"`
}

// FFSExtent mirrors FFS proto/ffs_meta.proto ExtentPB (stored in ino:<be64(ino)>/ext/<be64(slot)>/<be64(gen)>).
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
	ProjectedFiles      uint64    `json:"projected_files"`
	UnprojectedFiles    uint64    `json:"unprojected_files"`
	ExportedObjects     uint64    `json:"exported_objects"`
	ZeroCopyBytesMapped uint64    `json:"zero_copy_bytes_mapped"`
	DataBytesCopied     uint64    `json:"data_bytes_copied"` // Always 0!
	ZeroCopyReadsServed uint64    `json:"zero_copy_reads_served"`
	ZeroCopyBytesRead   uint64    `json:"zero_copy_bytes_read"`
	CacheStats          lru.Stats `json:"cache_stats"`
	MetaFormat          string    `json:"meta_format"`
}

type cachedFileMeta struct {
	ino     FFSInode
	extents []FFSExtent
}

// Options configures metadata wire format, LRU budget, and HTTP middleware.
type Options struct {
	MetaFormat MetaFormat   // FormatProtobuf (default) or FormatJSON
	CacheItems int          // LRU metadata cache item cap (default 4096)
	HTTPConfig httpx.Config // optional auth/rate-limit/metrics config
}

// Bridge implements a zero-copy dual-protocol metadata & read view between
// fos (S3 Object Storage) and FFS (POSIX Parallel File System) sharing the same FStore backend,
// using distributed FMeta CAS Inode range allocation, wire-compatible FFS Protobuf encoding,
// shared Blob reference counting, and LRU-cached zero-copy chunk reads.
type Bridge struct {
	backend    storage.Backend
	fosMeta    storage.Group
	inoAlloc   storage.Group
	refGroup   storage.Group
	metaFormat MetaFormat
	fileCache  *lru.Cache[string, cachedFileMeta]
	mw         *httpx.Middleware
	httpClient *http.Client

	mu                  sync.Mutex
	inoNext             uint64
	inoLimit            uint64
	reqSeq              atomic.Uint64
	projectedFiles      atomic.Uint64
	unprojectedFiles    atomic.Uint64
	exportedObjects     atomic.Uint64
	zeroCopyBytesMapped atomic.Uint64
	zeroCopyReads       atomic.Uint64
	zeroCopyBytesRead   atomic.Uint64
}

func New(backend storage.Backend, opts ...Options) *Bridge {
	o := Options{MetaFormat: FormatProtobuf, CacheItems: 4096}
	if len(opts) > 0 {
		if opts[0].MetaFormat != "" {
			o.MetaFormat = opts[0].MetaFormat
		}
		if opts[0].CacheItems > 0 {
			o.CacheItems = opts[0].CacheItems
		}
		o.HTTPConfig = opts[0].HTTPConfig
	}
	if o.HTTPConfig.Service == "" {
		o.HTTPConfig.Service = "fos_ffs_bridge"
	}
	return &Bridge{
		backend:    backend,
		fosMeta:    backend.Group([]byte("fos-v1")),
		inoAlloc:   backend.Group([]byte("ffs-ino-alloc")),
		refGroup:   backend.Group([]byte("ffs-blob-refs")),
		metaFormat: o.MetaFormat,
		fileCache:  lru.New[string, cachedFileMeta](o.CacheItems, 0),
		mw:         httpx.NewMiddleware(o.HTTPConfig),
		httpClient: &http.Client{Timeout: 15 * time.Second},
	}
}

func be64(v uint64) string { return fmt.Sprintf("%016x", v) }
func be32(v uint32) string { return fmt.Sprintf("%08x", v) }

func (b *Bridge) inoGroup(ino uint64) storage.Group {
	return b.backend.Group([]byte("ino:" + be64(ino)))
}

func (b *Bridge) dirGroup(dirIno uint64) storage.Group {
	return b.dirBucketGroup(dirIno, 0)
}

func (b *Bridge) dirBucketGroup(dirIno uint64, bucket uint32) storage.Group {
	return b.backend.Group([]byte("dir:" + be64(dirIno) + ":" + be32(bucket)))
}

func dirHashBucket(name string, shardCount uint32) uint32 {
	if shardCount <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(name))
	return h.Sum32() % shardCount
}

func (b *Bridge) nextReq(op string) string {
	return fmt.Sprintf("bridge-%s-%d-%d", op, time.Now().UnixNano(), b.reqSeq.Add(1))
}

func (b *Bridge) encodeInode(in FFSInode) []byte {
	if b.metaFormat == FormatJSON {
		raw, _ := json.Marshal(in)
		return raw
	}
	return MarshalInodePB(in)
}

func (b *Bridge) encodeDentry(d FFSDentry) []byte {
	if b.metaFormat == FormatJSON {
		raw, _ := json.Marshal(d)
		return raw
	}
	return MarshalDentryPB(d)
}

func (b *Bridge) encodeExtent(ex FFSExtent) []byte {
	if b.metaFormat == FormatJSON {
		raw, _ := json.Marshal(ex)
		return raw
	}
	return MarshalExtentPB(ex)
}

// allocInoLocked reserves globally unique Inode ranges of 1024 via FMeta CAS
// so restarts and multi-instance bridges never collide on Inode numbers.
func (b *Bridge) allocInoLocked(ctx context.Context) (uint64, error) {
	if b.inoNext < b.inoLimit {
		v := b.inoNext
		b.inoNext++
		return v, nil
	}
	key := []byte("next_ino")
	for attempt := 0; attempt < 8; attempt++ {
		raw, exists, err := b.inoAlloc.Get(ctx, key)
		if err != nil {
			return 0, err
		}
		var base uint64 = 100
		cmp := storage.Compare{Key: key}
		if exists {
			if parsed, perr := strconv.ParseUint(string(raw), 10, 64); perr == nil && parsed >= 100 {
				base = parsed
			}
			cmp.Exists = storage.BoolPtr(true)
			cmp.Value = raw
			cmp.CompareValue = true
		} else {
			cmp.Exists = storage.BoolPtr(false)
		}
		nextBase := base + inoRangeSize
		res, err := b.inoAlloc.ConditionalWrite(ctx, b.nextReq("ino-alloc"),
			[]storage.Compare{cmp},
			[]storage.Mutation{{Key: key, Value: []byte(strconv.FormatUint(nextBase, 10))}},
			nil,
		)
		if err != nil {
			return 0, err
		}
		if res.Matched {
			b.inoNext = base + 1
			b.inoLimit = nextBase
			return base, nil
		}
	}
	return 0, storage.ErrConflict
}

// adjustBlobRef atomically increments/decrements the shared cross-protocol reference count for a Blob.
func (b *Bridge) adjustBlobRef(ctx context.Context, tier string, seqID uint64, delta int64) (int64, error) {
	if tier == "" {
		tier = string(storage.TierHot)
	}
	key := []byte(fmt.Sprintf("ref/%s/%016x", tier, seqID))
	for attempt := 0; attempt < 8; attempt++ {
		raw, exists, err := b.refGroup.Get(ctx, key)
		if err != nil {
			return 0, err
		}
		var cur int64
		cmp := storage.Compare{Key: key}
		if exists {
			cur, _ = strconv.ParseInt(string(raw), 10, 64)
			cmp.Exists = storage.BoolPtr(true)
			cmp.Value = raw
			cmp.CompareValue = true
		} else {
			cmp.Exists = storage.BoolPtr(false)
		}
		next := cur + delta
		if next < 0 {
			next = 0
		}
		var mut storage.Mutation
		if next == 0 {
			mut = storage.Mutation{Key: key, Delete: true}
		} else {
			mut = storage.Mutation{Key: key, Value: []byte(strconv.FormatInt(next, 10))}
		}
		res, err := b.refGroup.ConditionalWrite(ctx, b.nextReq("blob-ref"), []storage.Compare{cmp}, []storage.Mutation{mut}, nil)
		if err != nil {
			return 0, err
		}
		if res.Matched {
			return next, nil
		}
	}
	return 0, storage.ErrConflict
}

// BlobRefCount returns the current cross-protocol reference count for a shared FStore Blob.
func (b *Bridge) BlobRefCount(ctx context.Context, tier storage.Tier, seqID uint64) (int64, error) {
	t := string(tier)
	if t == "" {
		t = string(storage.TierHot)
	}
	raw, ok, err := b.refGroup.Get(ctx, []byte(fmt.Sprintf("ref/%s/%016x", t, seqID)))
	if err != nil || !ok {
		return 0, err
	}
	v, _ := strconv.ParseInt(string(raw), 10, 64)
	return v, nil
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
	_, err = b.inoGroup(RootIno).Write(ctx, b.nextReq("root"), []storage.Mutation{
		{Key: []byte("attr"), Value: b.encodeInode(root)},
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
			de, err := UnmarshalDentry(raw)
			if err != nil {
				return 0, err
			}
			cur = de.ChildIno
			continue
		}
		childIno, err := b.allocInoLocked(ctx)
		if err != nil {
			return 0, err
		}
		ino := FFSInode{
			Ino:       childIno,
			FileType:  "DIRECTORY",
			Mode:      0o555,
			Nlink:     2,
			ParentIno: cur,
			Immutable: true,
			MtimeNS:   uint64(time.Now().UnixNano()),
		}
		if _, err := b.inoGroup(childIno).Write(ctx, b.nextReq("mkdir-ino"), []storage.Mutation{
			{Key: []byte("attr"), Value: b.encodeInode(ino)},
		}); err != nil {
			return 0, err
		}
		if _, err := dg.Write(ctx, b.nextReq("mkdir-de"), []storage.Mutation{
			{Key: []byte("d/" + seg), Value: b.encodeDentry(FFSDentry{ChildIno: childIno, FileType: "DIRECTORY"})},
		}); err != nil {
			return 0, err
		}
		cur = childIno
	}
	return cur, nil
}

// ProjectObjectToFFS maps a fos ObjectMeta into an immutable FFS POSIX file under
// /<mountPrefix>/<object.Key> with ZERO data copy, resolving each fos BlobExtent
// directly to FStore 128-bit Frozen Chunk IDs split along FFS 64 MiB logical slots,
// and incrementing shared Blob reference counts.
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
	referencedBlobs := make(map[string]uint64) // "tier|seq" -> seq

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
		referencedBlobs[string(tier)+"|"+ext.BlobID] = seqID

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

	ino, err := b.allocInoLocked(ctx)
	if err != nil {
		return FFSInode{}, nil, err
	}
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
	muts := make([]storage.Mutation, 0, 1+len(ffsExtents))
	muts = append(muts, storage.Mutation{Key: []byte("attr"), Value: b.encodeInode(attr)})
	for _, ex := range ffsExtents {
		exKey := fmt.Sprintf("ext/%s/%s", be64(ex.LogicalChunkIdx), be64(ex.CommitGen))
		muts = append(muts, storage.Mutation{Key: []byte(exKey), Value: b.encodeExtent(ex)})
	}
	if _, err := b.inoGroup(ino).Write(ctx, b.nextReq("proj-ino"), muts); err != nil {
		return FFSInode{}, nil, err
	}
	if _, err := b.dirGroup(parentIno).Write(ctx, b.nextReq("proj-de"), []storage.Mutation{
		{Key: []byte("d/" + fileName), Value: b.encodeDentry(FFSDentry{ChildIno: ino, FileType: "REGULAR"})},
	}); err != nil {
		return FFSInode{}, nil, err
	}

	for key, seqID := range referencedBlobs {
		tier := strings.SplitN(key, "|", 2)[0]
		_, _ = b.adjustBlobRef(ctx, tier, seqID, +1)
	}

	b.projectedFiles.Add(1)
	b.zeroCopyBytesMapped.Add(fileOff)
	b.putFileCache("/"+fullPath, attr, ffsExtents)
	return attr, ffsExtents, nil
}

// UnprojectPath removes a projected FFS POSIX file, invalidates cache, and decrements
// shared FStore Blob RefCounts so safe GC can reclaim blobs once refcount hits 0.
func (b *Bridge) UnprojectPath(ctx context.Context, ffsPath string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	clean := strings.Trim(path.Clean("/"+ffsPath), "/")
	if clean == "" {
		return errors.New("cannot unproject root")
	}
	parts := strings.Split(clean, "/")
	parentPath := strings.Join(parts[:len(parts)-1], "/")
	fileName := parts[len(parts)-1]

	parentIno, err := b.ResolvePath(ctx, "/"+parentPath)
	if err != nil {
		return err
	}
	ino, err := b.ResolvePath(ctx, "/"+clean)
	if err != nil {
		return err
	}
	rows, _ := b.inoGroup(ino.Ino).Scan(ctx, storage.ScanOptions{Prefix: []byte("ext/"), Limit: 1024})
	seen := make(map[string]uint64)
	delMuts := []storage.Mutation{{Key: []byte("attr"), Delete: true}}
	for _, r := range rows {
		delMuts = append(delMuts, storage.Mutation{Key: r.Key, Delete: true})
		if ex, uerr := UnmarshalExtent(r.Value); uerr == nil && ex.BlobSeqID != 0 {
			seen[ex.Tier+"|"+strconv.FormatUint(ex.BlobSeqID, 10)] = ex.BlobSeqID
		}
	}
	if _, err := b.dirGroup(parentIno.Ino).Write(ctx, b.nextReq("unproj-de"), []storage.Mutation{
		{Key: []byte("d/" + fileName), Delete: true},
	}); err != nil {
		return err
	}
	_, _ = b.inoGroup(ino.Ino).Write(ctx, b.nextReq("unproj-ino"), delMuts)
	for k, seqID := range seen {
		tier := strings.SplitN(k, "|", 2)[0]
		_, _ = b.adjustBlobRef(ctx, tier, seqID, -1)
	}
	b.fileCache.Delete("/" + clean)
	b.unprojectedFiles.Add(1)
	return nil
}

// SyncFosEventsOnce consumes fos-meta /v1/events (PUT -> auto-project, DELETE -> auto-unproject)
// to maintain a continuous live POSIX mirror of an S3 bucket.
func (b *Bridge) SyncFosEventsOnce(ctx context.Context, fosMetaURL, fosToken, mountPrefix, bucket string, afterSeq uint64) (lastSeq uint64, projected int, unprojected int, err error) {
	base := strings.TrimRight(fosMetaURL, "/")
	evURL := fmt.Sprintf("%s/v1/events?after=%d&limit=256", base, afterSeq)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, evURL, nil)
	if err != nil {
		return afterSeq, 0, 0, err
	}
	if fosToken != "" {
		req.Header.Set("X-Fos-Internal-Token", fosToken)
	}
	resp, err := b.httpClient.Do(req)
	if err != nil {
		return afterSeq, 0, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return afterSeq, 0, 0, fmt.Errorf("fos events HTTP %d", resp.StatusCode)
	}
	var evResp struct {
		Events []struct {
			Seq       uint64 `json:"seq"`
			EventType string `json:"event_type"`
			Bucket    string `json:"bucket"`
			Key       string `json:"key"`
		} `json:"events"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&evResp); err != nil {
		return afterSeq, 0, 0, err
	}
	lastSeq = afterSeq
	for _, ev := range evResp.Events {
		if ev.Seq > lastSeq {
			lastSeq = ev.Seq
		}
		if bucket != "" && ev.Bucket != bucket {
			continue
		}
		switch ev.EventType {
		case "PUT":
			metaURL := fmt.Sprintf("%s/v1/buckets/%s/objects/%s", base, url.PathEscape(ev.Bucket), ev.Key)
			mreq, _ := http.NewRequestWithContext(ctx, http.MethodGet, metaURL, nil)
			if fosToken != "" {
				mreq.Header.Set("X-Fos-Internal-Token", fosToken)
			}
			mresp, merr := b.httpClient.Do(mreq)
			if merr != nil {
				continue
			}
			if mresp.StatusCode < 300 {
				var obj FosObjectMeta
				if json.NewDecoder(mresp.Body).Decode(&obj) == nil && len(obj.Extents) > 0 {
					if _, _, perr := b.ProjectObjectToFFS(ctx, mountPrefix, obj); perr == nil {
						projected++
					}
				}
			}
			_ = mresp.Body.Close()
		case "DELETE":
			cleanKey := strings.TrimPrefix(path.Clean("/"+ev.Key), "/")
			ffsPath := "/" + strings.TrimPrefix(path.Clean("/"+mountPrefix+"/"+cleanKey), "/")
			if uerr := b.UnprojectPath(ctx, ffsPath); uerr == nil {
				unprojected++
			}
		}
	}
	return lastSeq, projected, unprojected, nil
}

func (b *Bridge) putFileCache(cleanPath string, ino FFSInode, extents []FFSExtent) {
	if !ino.Immutable {
		return
	}
	cp := append([]FFSExtent(nil), extents...)
	sort.Slice(cp, func(i, j int) bool { return cp[i].CommitGen < cp[j].CommitGen })
	b.fileCache.Put(cleanPath, cachedFileMeta{ino: ino, extents: cp}, int64(256+len(cp)*96))
}

func (b *Bridge) getFileCache(cleanPath string) (cachedFileMeta, bool) {
	return b.fileCache.Get(cleanPath)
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
			bucket := uint32(0)
			if curAttrRaw, ok, err := b.inoGroup(cur).Get(ctx, []byte("attr")); err == nil && ok {
				if curIno, uerr := UnmarshalInode(curAttrRaw); uerr == nil && curIno.DirShardCount > 1 {
					bucket = dirHashBucket(seg, curIno.DirShardCount)
				}
			}
			raw, ok, err := b.dirBucketGroup(cur, bucket).Get(ctx, []byte("d/"+seg))
			if err != nil {
				return FFSInode{}, err
			}
			if !ok && bucket != 0 {
				// Fallback to bucket 0 for non-sharded entries
				raw, ok, err = b.dirBucketGroup(cur, 0).Get(ctx, []byte("d/"+seg))
				if err != nil {
					return FFSInode{}, err
				}
			}
			if !ok {
				return FFSInode{}, storage.ErrNotFound
			}
			de, err := UnmarshalDentry(raw)
			if err != nil {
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
	return UnmarshalInode(raw)
}

func (b *Bridge) ListDir(ctx context.Context, ffsPath string) ([]string, error) {
	ino, err := b.ResolvePath(ctx, ffsPath)
	if err != nil {
		return nil, err
	}
	if ino.FileType != "DIRECTORY" {
		return nil, errors.New("not a directory")
	}
	shards := ino.DirShardCount
	if shards == 0 {
		shards = 1
	}
	seen := make(map[string]struct{})
	for bucket := uint32(0); bucket < shards; bucket++ {
		rows, err := b.dirBucketGroup(ino.Ino, bucket).Scan(ctx, storage.ScanOptions{Prefix: []byte("d/"), Limit: 1000})
		if err != nil {
			return nil, err
		}
		for _, r := range rows {
			seen[strings.TrimPrefix(string(r.Key), "d/")] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for name := range seen {
		out = append(out, name)
	}
	sort.Strings(out)
	return out, nil
}

// ReadFileZeroCopy reads [offset, offset+length) directly from FStore Frozen Chunks
// using LRU-cached FFS Extent metadata and 4 MiB chunked reads (safe against FStore's 8 MiB RPC limit).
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
			if ex, uerr := UnmarshalExtent(r.Value); uerr == nil {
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

	// Fast path: FFS LAYOUT_INLINE small files (<= 4 KiB stored directly in ino:<ino>/inline, 0 ChunkServer RPCs).
	if len(extents) == 0 && (ino.Inline || ino.Size <= 4096) {
		if inlineData, ok, err := b.inoGroup(ino.Ino).Get(ctx, []byte("inline")); err == nil && ok {
			end := offset + length
			if end > uint64(len(inlineData)) {
				end = uint64(len(inlineData))
			}
			if offset >= uint64(len(inlineData)) {
				return []byte{}, nil
			}
			out := append([]byte(nil), inlineData[offset:end]...)
			b.zeroCopyReads.Add(1)
			b.zeroCopyBytesRead.Add(uint64(len(out)))
			return out, nil
		}
	}

	buf := make([]byte, length)
	reqEnd := offset + length
	const maxChunkRead = 4 << 20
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
		for done := uint64(0); done < n; done += maxChunkRead {
			take := n - done
			if take > maxChunkRead {
				take = maxChunkRead
			}
			data, err := b.backend.ReadChunk(ctx, tier, []byte(ex.ChunkID), cOff+done, take)
			if err != nil {
				if rawID, derr := hex.DecodeString(ex.ChunkID); derr == nil {
					data, err = b.backend.ReadChunk(ctx, tier, rawID, cOff+done, take)
				}
			}
			if err != nil {
				return nil, fmt.Errorf("read chunk %s: %w", ex.ChunkID, err)
			}
			copy(buf[dstStart+done:dstStart+done+uint64(len(data))], data)
		}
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
		if ex, uerr := UnmarshalExtent(r.Value); uerr == nil && !ex.IsHole {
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
		UnprojectedFiles:    b.unprojectedFiles.Load(),
		ExportedObjects:     b.exportedObjects.Load(),
		ZeroCopyBytesMapped: b.zeroCopyBytesMapped.Load(),
		DataBytesCopied:     0,
		ZeroCopyReadsServed: b.zeroCopyReads.Load(),
		ZeroCopyBytesRead:   b.zeroCopyBytesRead.Load(),
		CacheStats:          b.fileCache.Stats(),
		MetaFormat:          string(b.metaFormat),
	}
}

func (b *Bridge) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok","service":"fos-ffs-bridge"}`))
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		st := b.Stats()
		fmt.Fprintf(w, "fos_ffs_bridge_projected_files_total %d\n", st.ProjectedFiles)
		fmt.Fprintf(w, "fos_ffs_bridge_unprojected_files_total %d\n", st.UnprojectedFiles)
		fmt.Fprintf(w, "fos_ffs_bridge_zero_copy_reads_total %d\n", st.ZeroCopyReadsServed)
		fmt.Fprintf(w, "fos_ffs_bridge_cache_hits_total %d\n", st.CacheStats.Hits)
		fmt.Fprintf(w, "fos_ffs_bridge_cache_misses_total %d\n", st.CacheStats.Misses)
		b.mw.WritePrometheusMetrics(w)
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
	mux.HandleFunc("POST /v1/project/batch", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			MountPrefix string          `json:"mount_prefix"`
			Objects     []FosObjectMeta `json:"objects"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		projected := 0
		var errs []string
		for _, obj := range req.Objects {
			if _, _, err := b.ProjectObjectToFFS(r.Context(), req.MountPrefix, obj); err != nil {
				errs = append(errs, obj.Key+": "+err.Error())
			} else {
				projected++
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"projected": projected, "errors": errs})
	})
	mux.HandleFunc("DELETE /v1/ffs/path", func(w http.ResponseWriter, r *http.Request) {
		if err := b.UnprojectPath(r.Context(), r.URL.Query().Get("path")); err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusNoContent)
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
	return b.mw.Wrap(mux)
}
