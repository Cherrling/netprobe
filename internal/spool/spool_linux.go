// Package spool stores immutable, checksummed batches before database delivery.
// It is Linux-only and requires a local filesystem supporting flock, rename and
// file/directory fsync. The directory must be private to the service.
package spool

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// HeaderSize is the fixed on-disk overhead reserved before an encoded batch.
const HeaderSize = 84
const maxFiles = 4096
const magic = "NPQUEUE1"

var checksumTable = crc32.MakeTable(crc32.Castagnoli)

var (
	ErrFull      = errors.New("spool capacity exceeded")
	ErrTooLarge  = errors.New("batch exceeds segment size")
	ErrEmpty     = errors.New("spool empty")
	ErrNotFound  = errors.New("batch no longer retained")
	ErrOrder     = errors.New("only oldest batch may be acknowledged")
	ErrClosed    = errors.New("spool closed")
	ErrUncertain = errors.New("spool I/O outcome uncertain; close and reopen")
)

type Options struct {
	Directory              string
	MaxBytes, SegmentBytes int64
	OverflowPolicy         string
}

// Batch is opaque to the queue. Payload must already include stable observation
// identities. ID is generated on append and preserved for INSERT deduplication.
type Batch struct {
	ID             string
	Payload        []byte
	First, Last    time.Time
	Records, Slots uint64
}

type Loss struct {
	Batches, Records, Slots uint64
	Bytes                   int64
	CountsOverflow          bool
	First, Last             time.Time
}

type Recovery struct {
	// A temporary file was never acknowledged by Append. Its contents are not
	// presumed valid; report bytes, not invented observation counts.
	DiscardedTemporaryBytes int64
}

type entry struct {
	seq    uint64
	name   string
	size   int64
	charge int64
	batch  Batch
}

type Queue struct {
	mu                sync.Mutex
	opts              Options
	dir, lock         *os.File
	entries           []entry
	bytes             int64
	blockSize         int64
	next              uint64
	closed, uncertain bool
}

// Open validates every retained segment before making the queue available.
// Corrupt committed segments are preserved and cause startup failure.
func Open(opts Options) (*Queue, Recovery, error) {
	var recovery Recovery
	if !filepath.IsAbs(opts.Directory) || opts.SegmentBytes < HeaderSize+1 ||
		opts.MaxBytes < opts.SegmentBytes || opts.MaxBytes > 1<<40 || opts.SegmentBytes > 64<<20 ||
		(opts.OverflowPolicy != "drop_oldest" && opts.OverflowPolicy != "drop_newest") {
		return nil, recovery, errors.New("invalid spool options")
	}
	if err := os.Mkdir(opts.Directory, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, recovery, err
	}
	info, err := os.Lstat(opts.Directory)
	if err != nil {
		return nil, recovery, err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, recovery, errors.New("spool directory must be a private directory (0700)")
	}
	dir, err := os.OpenFile(opts.Directory, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, recovery, err
	}
	lock, err := os.OpenFile(filepath.Join(opts.Directory, ".lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		dir.Close()
		return nil, recovery, err
	}
	q := &Queue{opts: opts, dir: dir, lock: lock, next: 1}
	fail := func(err error) (*Queue, Recovery, error) { q.Close(); return nil, recovery, err }
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fail(fmt.Errorf("lock spool: %w", err))
	}
	st, err := lock.Stat()
	if err != nil {
		return fail(err)
	}
	if !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Size() != 0 || st.Sys().(*syscall.Stat_t).Nlink != 1 {
		return fail(errors.New("invalid spool lock file"))
	}
	parent, err := os.Open(filepath.Dir(opts.Directory))
	if err != nil {
		return fail(err)
	}
	err = errors.Join(parent.Sync(), parent.Close())
	if err != nil {
		return fail(err)
	}
	var fs syscall.Statfs_t
	if err = syscall.Fstatfs(int(dir.Fd()), &fs); err != nil {
		return fail(err)
	}
	q.blockSize = fs.Bsize
	if q.blockSize <= 0 || q.blockSize > 1<<30 || opts.MaxBytes < q.blockSize {
		return fail(errors.New("unsupported spool filesystem block size or capacity"))
	}
	files, err := dir.ReadDir(maxFiles + 3)
	if err != nil && !errors.Is(err, io.EOF) {
		return fail(err)
	}
	if len(files) > maxFiles+2 {
		return fail(errors.New("spool directory entry limit exceeded"))
	}
	// Refuse unexpected entries. This is a dedicated queue directory, not a
	// generic cache: silently ignoring old formats could strand acknowledged data.
	for _, file := range files {
		name := file.Name()
		if name == ".lock" {
			continue
		}
		if name == ".pending" {
			st, e := os.Lstat(filepath.Join(opts.Directory, name))
			if e != nil {
				return fail(e)
			}
			if !st.Mode().IsRegular() {
				return fail(errors.New("invalid spool temporary file"))
			}
			recovery.DiscardedTemporaryBytes = st.Size()
			continue
		}
		seq, id, e := parseName(name)
		if e != nil {
			return fail(e)
		}
		if len(q.entries) >= maxFiles {
			return fail(errors.New("spool file count exceeds limit"))
		}
		ent, e := q.read(name, seq, id, false)
		if e != nil {
			return fail(e)
		}
		q.entries = append(q.entries, ent)
		q.bytes += ent.charge
		if q.bytes > opts.MaxBytes {
			return fail(errors.New("existing spool exceeds configured byte limit"))
		}
		if seq >= q.next {
			if seq == ^uint64(0) {
				return fail(errors.New("spool sequence exhausted"))
			}
			q.next = seq + 1
		}
	}
	sort.Slice(q.entries, func(i, j int) bool { return q.entries[i].seq < q.entries[j].seq })
	for i := 1; i < len(q.entries); i++ {
		if q.entries[i-1].seq == q.entries[i].seq {
			return fail(errors.New("duplicate spool sequence"))
		}
	}
	if recovery.DiscardedTemporaryBytes > 0 || hasPending(files) {
		if err = os.Remove(filepath.Join(opts.Directory, ".pending")); err != nil {
			return fail(err)
		}
	}
	// Also commits a recovered rename/unlink whose prior directory fsync may
	// have failed. No recovered batch is served before this succeeds.
	if err = dir.Sync(); err != nil {
		return fail(err)
	}
	return q, recovery, nil
}

func hasPending(files []os.DirEntry) bool {
	for _, f := range files {
		if f.Name() == ".pending" {
			return true
		}
	}
	return false
}

func parseName(name string) (uint64, string, error) {
	if len(name) != 57 || name[20] != '-' || !strings.HasSuffix(name, ".npq") {
		return 0, "", errors.New("unexpected file in spool directory")
	}
	seq, err := strconv.ParseUint(name[:20], 10, 64)
	id := name[21:53]
	raw, e := hex.DecodeString(id)
	if err != nil || e != nil || seq == 0 || len(raw) != 16 || name[:20] != fmt.Sprintf("%020d", seq) || id != strings.ToLower(id) {
		return 0, "", errors.New("invalid spool filename")
	}
	return seq, id, nil
}

func (q *Queue) state() error {
	if q.closed {
		return ErrClosed
	}
	if q.uncertain {
		return ErrUncertain
	}
	return nil
}

func (q *Queue) poison(err error) error {
	q.uncertain = true
	return errors.Join(ErrUncertain, err)
}

// Append synchronously persists one batch. A nonempty ID is rejected so callers
// cannot accidentally replace a retained batch. Loss is meaningful even on error:
// drop_oldest may have removed records before a later disk failure.
func (q *Queue) Append(b Batch) (id string, loss Loss, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err = q.state(); err != nil {
		return
	}
	if b.ID != "" || len(b.Payload) == 0 || b.Records == 0 || b.First.IsZero() || b.Last.Before(b.First) {
		err = errors.New("invalid spool batch")
		return
	}
	size := int64(HeaderSize) + int64(len(b.Payload))
	if size > q.opts.SegmentBytes {
		err = ErrTooLarge
		return
	}
	charge := q.charge(size)
	if charge > q.opts.MaxBytes {
		err = ErrTooLarge
		return
	}
	if q.next == ^uint64(0) {
		err = errors.New("spool sequence exhausted")
		return
	}
	if q.opts.OverflowPolicy == "drop_newest" && (q.bytes+charge > q.opts.MaxBytes || len(q.entries) >= maxFiles) {
		loss.add(b, size)
		err = ErrFull
		return
	}
	for q.bytes+charge > q.opts.MaxBytes || len(q.entries) >= maxFiles {
		old := q.entries[0]
		if e := q.removeHead(); e != nil {
			err = e
			return
		}
		loss.add(old.batch, old.size)
	}
	var identity [16]byte
	if _, err = rand.Read(identity[:]); err != nil {
		return
	}
	b.ID = hex.EncodeToString(identity[:])
	name := fmt.Sprintf("%020d-%s.npq", q.next, b.ID)
	head := encodeHeader(q.next, b)
	crc := crc32.Update(0, checksumTable, head[:80])
	crc = crc32.Update(crc, checksumTable, b.Payload)
	binary.LittleEndian.PutUint32(head[80:], crc)
	f, e := os.OpenFile(filepath.Join(q.opts.Directory, ".pending"), os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0600)
	if e != nil {
		err = q.poison(e)
		return
	}
	if _, e = f.Write(head); e == nil {
		_, e = f.Write(b.Payload)
	}
	if e == nil {
		e = f.Sync()
	}
	if e == nil {
		var st os.FileInfo
		st, e = f.Stat()
		if e == nil && st.Sys().(*syscall.Stat_t).Blocks*512 > charge {
			e = errors.New("filesystem allocated more than reserved spool blocks")
		}
	}
	e = errors.Join(e, f.Close())
	if e != nil {
		err = q.poison(e)
		return
	}
	if e = os.Rename(filepath.Join(q.opts.Directory, ".pending"), filepath.Join(q.opts.Directory, name)); e != nil {
		err = q.poison(e)
		return
	}
	if e = q.dir.Sync(); e != nil {
		err = q.poison(e)
		return
	}
	// Keep only metadata in memory, never the caller's payload backing array.
	b.Payload = nil
	q.entries = append(q.entries, entry{seq: q.next, name: name, size: size, charge: charge, batch: b})
	q.next++
	q.bytes += charge
	return b.ID, loss, nil
}

func (l *Loss) add(b Batch, size int64) {
	if l.Batches == 0 || b.First.Before(l.First) {
		l.First = b.First
	}
	if l.Batches == 0 || b.Last.After(l.Last) {
		l.Last = b.Last
	}
	l.Batches++
	l.Records = l.sum(l.Records, b.Records)
	l.Slots = l.sum(l.Slots, b.Slots)
	l.Bytes += size
}

func (l *Loss) sum(a, b uint64) uint64 {
	if b > ^uint64(0)-a {
		l.CountsOverflow = true
		return ^uint64(0)
	}
	return a + b
}

// Peek returns an independent payload copy. Callers must not accumulate unbounded
// peeks. An overflow can evict this batch while it is being sent; Ack then returns
// ErrNotFound without touching the next batch.
func (q *Queue) Peek() (Batch, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.state(); err != nil {
		return Batch{}, err
	}
	if len(q.entries) == 0 {
		return Batch{}, ErrEmpty
	}
	head := q.entries[0]
	e, err := q.read(head.name, head.seq, head.batch.ID, true)
	if err != nil {
		return Batch{}, q.poison(err)
	}
	return e.batch, nil
}

func (q *Queue) Ack(id string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.state(); err != nil {
		return err
	}
	for i, e := range q.entries {
		if e.batch.ID == id {
			if i != 0 {
				return ErrOrder
			}
			return q.removeHead()
		}
	}
	return ErrNotFound
}

func (q *Queue) removeHead() error {
	e := q.entries[0]
	if err := os.Remove(filepath.Join(q.opts.Directory, e.name)); err != nil {
		return q.poison(err)
	}
	if err := q.dir.Sync(); err != nil {
		return q.poison(err)
	}
	q.bytes -= e.charge
	copy(q.entries, q.entries[1:])
	q.entries[len(q.entries)-1] = entry{}
	q.entries = q.entries[:len(q.entries)-1]
	return nil
}

// Usage counts filesystem-block-rounded segment allocation. Filesystem metadata
// and journals are additional overhead, bounded in count by the file limit.
func (q *Queue) Usage() (bytes int64, batches int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.bytes, len(q.entries)
}

// CheckPayloads validates retained application payloads before accepting new
// writes. It reads one segment at a time; the callback must not retain payloads
// or call Queue methods. A validation failure never deletes a segment.
func (q *Queue) CheckPayloads(validate func(Batch) error) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := q.state(); err != nil {
		return err
	}
	if validate == nil {
		return errors.New("missing spool payload validator")
	}
	for _, head := range q.entries {
		item, err := q.read(head.name, head.seq, head.batch.ID, true)
		if err != nil {
			return q.poison(err)
		}
		if err = validate(item.batch); err != nil {
			return err
		}
	}
	return nil
}

func (q *Queue) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return nil
	}
	q.closed = true
	// Closing releases flock; do not remove the lock inode while another opener
	// may already be waiting on it.
	return errors.Join(q.lock.Close(), q.dir.Close())
}

func encodeHeader(seq uint64, b Batch) []byte {
	h := make([]byte, HeaderSize)
	copy(h, magic)
	binary.LittleEndian.PutUint64(h[8:], seq)
	raw, _ := hex.DecodeString(b.ID)
	copy(h[16:32], raw)
	binary.LittleEndian.PutUint64(h[32:], uint64(b.First.Unix()))
	binary.LittleEndian.PutUint32(h[40:], uint32(b.First.Nanosecond()))
	binary.LittleEndian.PutUint64(h[44:], uint64(b.Last.Unix()))
	binary.LittleEndian.PutUint32(h[52:], uint32(b.Last.Nanosecond()))
	binary.LittleEndian.PutUint64(h[56:], b.Records)
	binary.LittleEndian.PutUint64(h[64:], b.Slots)
	binary.LittleEndian.PutUint64(h[72:], uint64(len(b.Payload)))
	return h
}

func (q *Queue) read(name string, seq uint64, id string, payload bool) (entry, error) {
	var ent entry
	f, err := os.OpenFile(filepath.Join(q.opts.Directory, name), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return ent, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return ent, err
	}
	if !st.Mode().IsRegular() || st.Sys().(*syscall.Stat_t).Nlink != 1 || st.Mode().Perm()&0077 != 0 || st.Size() < HeaderSize+1 || st.Size() > q.opts.SegmentBytes {
		return ent, fmt.Errorf("invalid spool segment %s", name)
	}
	var h [HeaderSize]byte
	if _, err = io.ReadFull(f, h[:]); err != nil {
		return ent, err
	}
	length := binary.LittleEndian.Uint64(h[72:])
	if string(h[:8]) != magic || binary.LittleEndian.Uint64(h[8:]) != seq ||
		hex.EncodeToString(h[16:32]) != id || length != uint64(st.Size()-HeaderSize) ||
		binary.LittleEndian.Uint32(h[40:]) >= 1e9 || binary.LittleEndian.Uint32(h[52:]) >= 1e9 {
		return ent, fmt.Errorf("invalid spool header %s", name)
	}
	b := Batch{ID: id, First: time.Unix(int64(binary.LittleEndian.Uint64(h[32:])), int64(binary.LittleEndian.Uint32(h[40:]))).UTC(),
		Last:    time.Unix(int64(binary.LittleEndian.Uint64(h[44:])), int64(binary.LittleEndian.Uint32(h[52:]))).UTC(),
		Records: binary.LittleEndian.Uint64(h[56:]), Slots: binary.LittleEndian.Uint64(h[64:])}
	if b.Records == 0 || b.First.IsZero() || b.Last.Before(b.First) {
		return ent, fmt.Errorf("invalid spool bounds %s", name)
	}
	sum := crc32.New(checksumTable)
	sum.Write(h[:80])
	if payload {
		b.Payload = make([]byte, int(length))
		if _, err = io.ReadFull(f, b.Payload); err != nil {
			return ent, err
		}
		sum.Write(b.Payload)
	} else {
		if _, err = io.CopyN(sum, f, int64(length)); err != nil {
			return ent, err
		}
	}
	if sum.Sum32() != binary.LittleEndian.Uint32(h[80:]) {
		return ent, fmt.Errorf("spool checksum mismatch %s", name)
	}
	charge := q.charge(st.Size())
	if actual := st.Sys().(*syscall.Stat_t).Blocks * 512; actual > charge {
		charge = actual
	}
	return entry{seq: seq, name: name, size: st.Size(), charge: charge, batch: b}, nil
}

func (q *Queue) charge(size int64) int64 {
	return ((size + q.blockSize - 1) / q.blockSize) * q.blockSize
}
