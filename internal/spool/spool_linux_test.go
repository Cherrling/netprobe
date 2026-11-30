package spool

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func options(t *testing.T, policy string) Options {
	t.Helper()
	return Options{Directory: filepath.Join(t.TempDir(), "queue"), MaxBytes: 8192, SegmentBytes: 512, OverflowPolicy: policy}
}
func batch(text string) Batch {
	return Batch{Payload: []byte(text), Records: 2, Slots: 10, First: time.Date(2026, 11, 30, 12, 0, 0, 123456789, time.UTC), Last: time.Date(2026, 11, 30, 12, 0, 1, 987654321, time.UTC)}
}
func openQueue(t *testing.T, o Options) *Queue {
	t.Helper()
	q, _, err := Open(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := q.Close(); err != nil {
			t.Error(err)
		}
	})
	return q
}
func TestPersistenceIdentityAndAcknowledgement(t *testing.T) {
	o := options(t, "drop_oldest")
	q := openQueue(t, o)
	b := batch("first")
	id, loss, err := q.Append(b)
	if err != nil || loss.Batches != 0 {
		t.Fatalf("%+v %v", loss, err)
	}
	b.Payload[0] = 'X'
	id2, _, err := q.Append(batch("second"))
	if err != nil {
		t.Fatal(err)
	}
	if err = q.Ack(id2); !errors.Is(err, ErrOrder) {
		t.Fatal(err)
	}
	if _, _, err = Open(o); err == nil {
		t.Fatal("concurrent owner allowed")
	}
	if err = q.Close(); err != nil {
		t.Fatal(err)
	}
	q = openQueue(t, o)
	got, err := q.Peek()
	if err != nil || got.ID != id || string(got.Payload) != "first" || !got.First.Equal(b.First) || !got.Last.Equal(b.Last) || got.Slots != 10 {
		t.Fatalf("%+v %v", got, err)
	}
	if err = q.Ack(id); err != nil {
		t.Fatal(err)
	}
	if err = q.Ack(id); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	q.Close()
	q = openQueue(t, o)
	got, err = q.Peek()
	if err != nil || got.ID != id2 {
		t.Fatalf("%+v %v", got, err)
	}
	if err = q.Ack(id2); err != nil {
		t.Fatal(err)
	}
	if _, err = q.Peek(); !errors.Is(err, ErrEmpty) {
		t.Fatal(err)
	}
	if size, n := q.Usage(); size != 0 || n != 0 {
		t.Fatalf("%d %d", size, n)
	}
	if err = q.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = q.Peek(); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestCapacityPoliciesAndEvictedInflight(t *testing.T) {
	for _, policy := range []string{"drop_oldest", "drop_newest"} {
		t.Run(policy, func(t *testing.T) {
			o := options(t, policy)
			o.MaxBytes = 4096
			q := openQueue(t, o)
			b := batch(strings.Repeat("a", 200))
			id, _, err := q.Append(b)
			if err != nil {
				t.Fatal(err)
			}
			next := batch(strings.Repeat("b", 200))
			next.First = next.First.Add(time.Hour)
			next.Last = next.Last.Add(time.Hour)
			id2, loss, err := q.Append(next)
			if loss.Batches != 1 || loss.Records != 2 || loss.Slots != 10 || loss.Bytes != 284 || loss.CountsOverflow {
				t.Fatalf("%+v", loss)
			}
			got, e := q.Peek()
			if e != nil {
				t.Fatal(e)
			}
			if policy == "drop_newest" {
				if !errors.Is(err, ErrFull) || id2 != "" || got.ID != id || !loss.First.Equal(next.First) {
					t.Fatalf("%+v %v", loss, err)
				}
			} else {
				if err != nil || got.ID != id2 || !loss.First.Equal(b.First) {
					t.Fatalf("%+v %v", loss, err)
				}
				if err = q.Ack(id); !errors.Is(err, ErrNotFound) {
					t.Fatal(err)
				}
			}
			if size, n := q.Usage(); size > o.MaxBytes || n != 1 {
				t.Fatalf("%d %d", size, n)
			}
			before, _ := q.Usage()
			if _, _, err = q.Append(batch(strings.Repeat("x", 513))); !errors.Is(err, ErrTooLarge) {
				t.Fatal(err)
			}
			after, _ := q.Usage()
			if before != after {
				t.Fatal("oversize evicted data")
			}
		})
	}
}

func TestRecoveryRejectsCorruptionAndTruncation(t *testing.T) {
	for _, kind := range []string{"payload", "header", "truncated", "extra", "version", "filename", "symlink", "fifo", "hardlink"} {
		t.Run(kind, func(t *testing.T) {
			o := options(t, "drop_oldest")
			q := openQueue(t, o)
			if _, _, err := q.Append(batch("important data")); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(o.Directory, q.entries[0].name)
			q.Close()
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			switch kind {
			case "payload":
				data[len(data)-1] ^= 1
			case "header":
				data[56] ^= 1
			case "truncated":
				data = data[:len(data)-1]
			case "extra":
				data = append(data, 0)
			case "version":
				data[7] = '2'
			case "filename":
				newPath := filepath.Join(o.Directory, "00000000000000000002-"+filepath.Base(path)[21:])
				if err = os.Rename(path, newPath); err != nil {
					t.Fatal(err)
				}
				path = newPath
			case "fifo":
				os.Remove(path)
				if err = syscall.Mkfifo(path, 0600); err != nil {
					t.Fatal(err)
				}
			case "hardlink":
				if err = os.Link(path, filepath.Join(t.TempDir(), "linked")); err != nil {
					t.Fatal(err)
				}
			case "symlink":
				other := filepath.Join(t.TempDir(), "other")
				os.WriteFile(other, data, 0600)
				os.Remove(path)
				os.Symlink(other, path)
			}
			if kind != "filename" && kind != "symlink" && kind != "fifo" && kind != "hardlink" {
				if err = os.WriteFile(path, data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if q, _, err = Open(o); err == nil {
				q.Close()
				t.Fatal("corruption accepted")
			}
			if _, err = os.Lstat(path); err != nil {
				t.Fatal("corrupt evidence removed", err)
			}
		})
	}
}

func TestPendingRecoveryAndSecurity(t *testing.T) {
	o := options(t, "drop_oldest")
	q := openQueue(t, o)
	q.Close()
	pending := filepath.Join(o.Directory, ".pending")
	if err := os.WriteFile(pending, []byte("torn"), 0600); err != nil {
		t.Fatal(err)
	}
	q, r, err := Open(o)
	if err != nil || r.DiscardedTemporaryBytes != 4 {
		t.Fatalf("%+v %v", r, err)
	}
	q.Close()
	if _, err = os.Stat(pending); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	os.Chmod(o.Directory, 0755)
	if q, _, err = Open(o); err == nil {
		q.Close()
		t.Fatal("insecure directory accepted")
	}
	os.Chmod(o.Directory, 0700)
	os.WriteFile(filepath.Join(o.Directory, "unknown"), []byte("x"), 0600)
	if q, _, err = Open(o); err == nil {
		q.Close()
		t.Fatal("unknown data ignored")
	}
}

func TestFileLimitAndCountOverflow(t *testing.T) {
	o := options(t, "drop_newest")
	o.MaxBytes = 64 << 20
	q := openQueue(t, o)
	for i := 0; i < maxFiles; i++ {
		if _, _, err := q.Append(batch("x")); err != nil {
			t.Fatal(err)
		}
	}
	if _, loss, err := q.Append(batch("x")); !errors.Is(err, ErrFull) || loss.Batches != 1 {
		t.Fatalf("%+v %v", loss, err)
	}
	if _, n := q.Usage(); n != maxFiles {
		t.Fatal(n)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	q = openQueue(t, o)
	if _, n := q.Usage(); n != maxFiles {
		t.Fatal("recovery count", n)
	}
	l := Loss{}
	b := batch("x")
	b.Slots = ^uint64(0)
	b.Records = ^uint64(0)
	l.add(b, 1)
	l.add(b, 1)
	if !l.CountsOverflow || l.Slots != ^uint64(0) || l.Records != ^uint64(0) {
		t.Fatalf("%+v", l)
	}
}

// Separate processes exercise actual flock release and unflushed Go state at
// SIGKILL, and an OS-enforced partial write without changing the test runner.
func TestProcessRecovery(t *testing.T) {
	for _, mode := range []string{"kill", "write_limit"} {
		t.Run(mode, func(t *testing.T) {
			o := options(t, "drop_oldest")
			cmd := exec.Command(os.Args[0], "-test.run=^TestSpoolHelper$")
			cmd.Env = append(os.Environ(), "NETPROBE_SPOOL_HELPER="+mode, "NETPROBE_SPOOL_DIR="+o.Directory)
			stdout, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			stdin, err := cmd.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			if err = cmd.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				stdin.Close()
				if cmd.ProcessState == nil {
					cmd.Process.Kill()
					cmd.Wait()
				}
			})
			ready := make(chan string, 1)
			go func() {
				s := bufio.NewScanner(stdout)
				if s.Scan() {
					ready <- s.Text()
				} else {
					ready <- ""
				}
			}()
			var id string
			select {
			case id = <-ready:
			case <-time.After(10 * time.Second):
				t.Fatal("child not ready")
			}
			if mode == "kill" {
				if len(id) != 32 {
					cmd.Wait()
					t.Fatalf("child: %q %s", id, stderr.String())
				}
				cmd.Process.Kill()
				cmd.Wait()
				q := openQueue(t, o)
				got, err := q.Peek()
				if err != nil || got.ID != id || string(got.Payload) != "durable" {
					t.Fatalf("%+v %v", got, err)
				}
			} else {
				if err = cmd.Wait(); err != nil || id != "uncertain" {
					t.Fatalf("%q %v %s", id, err, stderr.String())
				}
				q, r, err := Open(o)
				if err != nil {
					t.Fatal(err)
				}
				defer q.Close()
				if r.DiscardedTemporaryBytes == 0 {
					t.Fatal("partial write not retained for recovery")
				}
				got, err := q.Peek()
				if err != nil || string(got.Payload) != "durable" {
					t.Fatalf("%+v %v", got, err)
				}
			}
		})
	}
}

func TestSpoolHelper(t *testing.T) {
	mode := os.Getenv("NETPROBE_SPOOL_HELPER")
	if mode == "" {
		return
	}
	q, _, err := Open(Options{Directory: os.Getenv("NETPROBE_SPOOL_DIR"), MaxBytes: 8192, SegmentBytes: 512, OverflowPolicy: "drop_oldest"})
	if err != nil {
		t.Fatal(err)
	}
	id, _, err := q.Append(batch("durable"))
	if err != nil {
		t.Fatal(err)
	}
	if mode == "kill" {
		fmt.Println(id)
		var b [1]byte
		os.Stdin.Read(b[:])
		os.Exit(0)
	}
	// First batch is smaller than this limit; the next segment header succeeds
	// and its payload is partially written before the kernel returns EFBIG.
	if err = syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: 100, Max: 100}); err != nil {
		t.Fatal(err)
	}
	_, _, err = q.Append(batch(strings.Repeat("x", 200)))
	if !errors.Is(err, ErrUncertain) {
		t.Fatal(err)
	}
	if _, err = q.Peek(); !errors.Is(err, ErrUncertain) {
		t.Fatal("failed queue still usable", err)
	}
	fmt.Println("uncertain")
	os.Exit(0)
}

// This destructive space test is opt-in and only runs on a tiny disposable tmpfs.
// scripts/test-spool.sh supplies an isolated container mount; never fill /tmp.
func TestDiskFull(t *testing.T) {
	root := os.Getenv("NETPROBE_SPOOL_ENOSPC_DIR")
	if root == "" {
		t.Skip("requires disposable tiny tmpfs via scripts/test-spool.sh")
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(root, &fs); err != nil {
		t.Fatal(err)
	}
	if fs.Type != 0x01021994 || fs.Blocks*uint64(fs.Bsize) > 4<<20 {
		t.Fatal("refuse to fill anything except a <=4 MiB tmpfs")
	}
	work, err := os.MkdirTemp(root, "spool-full-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(work)
	o := Options{Directory: filepath.Join(work, "queue"), MaxBytes: 1 << 20, SegmentBytes: 4096, OverflowPolicy: "drop_oldest"}
	q := openQueue(t, o)
	id, _, err := q.Append(batch("survives disk full"))
	if err != nil {
		t.Fatal(err)
	}
	filler := filepath.Join(work, "fill")
	f, err := os.Create(filler)
	if err != nil {
		t.Fatal(err)
	}
	block := make([]byte, 4096)
	for {
		_, err = f.Write(block)
		if err != nil {
			break
		}
	}
	if e := f.Close(); e != nil {
		t.Fatal(e)
	}
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatal("not a real ENOSPC", err)
	}
	_, _, err = q.Append(batch("must not be acknowledged"))
	if !errors.Is(err, ErrUncertain) || !errors.Is(err, syscall.ENOSPC) {
		t.Fatal(err)
	}
	if e := q.Close(); e != nil {
		t.Fatal(e)
	}
	if e := os.Remove(filler); e != nil {
		t.Fatal(e)
	}
	q = openQueue(t, o)
	got, err := q.Peek()
	if err != nil || got.ID != id || string(got.Payload) != "survives disk full" {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestPostOpenCorruptionPoisonsQueue(t *testing.T) {
	o := options(t, "drop_oldest")
	q := openQueue(t, o)
	id, _, err := q.Append(batch("original"))
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(o.Directory, q.entries[0].name)
	if err = os.Truncate(file, HeaderSize); err != nil {
		t.Fatal(err)
	}
	if _, err = q.Peek(); !errors.Is(err, ErrUncertain) {
		t.Fatal(err)
	}
	if err = q.Ack(id); !errors.Is(err, ErrUncertain) {
		t.Fatal("corrupt batch could be deleted", err)
	}
}

func TestConcurrentAppendPeekAck(t *testing.T) {
	o := options(t, "drop_oldest")
	o.MaxBytes = 1 << 20
	q := openQueue(t, o)
	done := make(chan error, 1)
	go func() {
		for i := 0; i < 100; i++ {
			if _, _, err := q.Append(batch(fmt.Sprint(i))); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	count := 0
	deadline := time.Now().Add(10 * time.Second)
	for count < 100 {
		got, err := q.Peek()
		if errors.Is(err, ErrEmpty) {
			if time.Now().After(deadline) {
				t.Fatal("writer did not finish")
			}
			time.Sleep(time.Millisecond)
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if string(got.Payload) != fmt.Sprint(count) {
			t.Fatalf("out of order %q", got.Payload)
		}
		if err = q.Ack(got.ID); err != nil {
			t.Fatal(err)
		}
		count++
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func BenchmarkDurableBatch(b *testing.B) {
	for _, size := range []int{1024, 65536, 1 << 20} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			q, _, err := Open(Options{Directory: filepath.Join(b.TempDir(), "queue"), MaxBytes: 8 << 20, SegmentBytes: 2 << 20, OverflowPolicy: "drop_oldest"})
			if err != nil {
				b.Fatal(err)
			}
			defer q.Close()
			record := batch(strings.Repeat("x", size))
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				id, _, err := q.Append(record)
				if err != nil {
					b.Fatal(err)
				}
				if err = q.Ack(id); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestUncertainDirectorySyncRecovery(t *testing.T) {
	o := options(t, "drop_oldest")
	q := openQueue(t, o)
	first, _, err := q.Append(batch("first"))
	if err != nil {
		t.Fatal(err)
	}
	if err = q.dir.Close(); err != nil {
		t.Fatal(err)
	}
	id, _, err := q.Append(batch("unconfirmed"))
	if !errors.Is(err, ErrUncertain) || id != "" {
		t.Fatalf("%q %v", id, err)
	}
	if _, err = q.Peek(); !errors.Is(err, ErrUncertain) {
		t.Fatal(err)
	}
	if err = q.Close(); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	q = openQueue(t, o)
	if err = q.Ack(first); err != nil {
		t.Fatal(err)
	}
	got, err := q.Peek()
	if err != nil || string(got.Payload) != "unconfirmed" || len(got.ID) != 32 {
		t.Fatalf("%+v %v", got, err)
	}
	// The unlink may already have happened even if its directory sync failed.
	if err = q.dir.Close(); err != nil {
		t.Fatal(err)
	}
	if err = q.Ack(got.ID); !errors.Is(err, ErrUncertain) {
		t.Fatal(err)
	}
	if err = q.Close(); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	q = openQueue(t, o)
	if _, err = q.Peek(); !errors.Is(err, ErrEmpty) {
		t.Fatal(err)
	}
}

func TestInvalidLockAndMemoryLimit(t *testing.T) {
	o := options(t, "drop_oldest")
	oversized := o
	oversized.MaxBytes = 1 << 30
	oversized.SegmentBytes = 65 << 20
	if q, _, err := Open(oversized); err == nil {
		q.Close()
		t.Fatal("unbounded replay allocation accepted")
	}
	q := openQueue(t, o)
	q.Close()
	if err := os.WriteFile(filepath.Join(o.Directory, ".lock"), []byte("unknown"), 0600); err != nil {
		t.Fatal(err)
	}
	if q, _, err := Open(o); err == nil {
		q.Close()
		t.Fatal("nonempty lock accepted")
	}
}
