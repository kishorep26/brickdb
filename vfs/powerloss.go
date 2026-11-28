package vfs

import (
	"io"
	"math/rand"
	"os"
	"strings"
	"sync"
)

// PowerLoss is an in-memory FS that models what survives a power failure.
// It exists to test durability and write-ordering, which process-kill tests
// cannot: after SIGKILL the OS page cache still holds every write.
//
//   - WriteAt and Truncate are visible to readers immediately but are
//     volatile until the file's Sync.
//   - File creation and removal are volatile until SyncDir; Rename is atomic
//     and durable (matching OS.Rename, which syncs the directory).
//   - Freeze(n) simulates the moment power is cut: after n more mutating
//     operations, nothing else becomes durable, although the process keeps
//     running and every call still "succeeds".
//   - Crash(mode) then discards volatile state according to mode and reopens
//     the world from what was durable.
//
// Page-sized data writes are kept or dropped whole (BrickDB assumes atomic
// page writes); writes to files ending in TornSuffix may be torn.
type PowerLoss struct {
	mu       sync.Mutex
	cur      map[string]*plFile // namespace as the process sees it
	issued   map[string]*plFile // namespace as of the freeze (CrashAllWrites)
	durable  map[string]*plFile // namespace that survives a crash
	ops      int
	freezeAt int
	frozen   bool
	rng      *rand.Rand
	syncs    int
	failSync func(name string) error
	names    map[*plFile]string
	torn     string
}

type plOp struct {
	trunc bool
	off   int64
	data  []byte
}

type plFile struct {
	durable, cur []byte
	pending      []plOp
}

// CrashMode selects which unsynced writes survive Crash.
type CrashMode int

// Crash modes.
const (
	// CrashSyncedOnly keeps only synced state.
	CrashSyncedOnly CrashMode = iota
	// CrashAllWrites keeps every write issued before the freeze, as if the
	// disk cache happened to be flushed.
	CrashAllWrites
	// CrashRandom keeps a random subset of unsynced writes (in any order) and
	// may tear writes to files ending in TornSuffix.
	CrashRandom
)

// NewPowerLoss returns an empty power-loss file system whose random choices
// are driven by seed.
func NewPowerLoss(seed int64) *PowerLoss {
	return &PowerLoss{
		cur: map[string]*plFile{}, issued: map[string]*plFile{}, durable: map[string]*plFile{}, names: map[*plFile]string{},
		rng: rand.New(rand.NewSource(seed)), freezeAt: -1, torn: ".wal",
	}
}

// FailSync installs a hook consulted on every Sync; a non-nil error is
// returned to the caller and the sync does not happen.
func (p *PowerLoss) FailSync(fn func(name string) error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failSync = fn
}

// Freeze cuts power after n more mutating operations (writes, truncates,
// syncs, renames).
func (p *PowerLoss) Freeze(n int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.freezeAt = p.ops + n
}

// Frozen reports whether power has been cut.
func (p *PowerLoss) Frozen() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.frozen
}

// Syncs returns the number of successful file syncs.
func (p *PowerLoss) Syncs() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.syncs
}

// tick counts a mutating operation and reports whether it may become durable.
func (p *PowerLoss) tick() bool {
	if p.frozen {
		return false
	}
	p.ops++
	if p.freezeAt >= 0 && p.ops > p.freezeAt {
		p.frozen = true
		return false
	}
	return true
}

func applyOp(b []byte, o plOp) []byte {
	if o.trunc {
		if o.off <= int64(len(b)) {
			return b[:o.off]
		}
		nb := make([]byte, o.off)
		copy(nb, b)
		return nb
	}
	end := o.off + int64(len(o.data))
	if end > int64(len(b)) {
		nb := make([]byte, end)
		copy(nb, b)
		b = nb
	}
	copy(b[o.off:], o.data)
	return b
}

// OpenFile implements FS.
func (p *PowerLoss) OpenFile(name string) (File, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	f, ok := p.cur[name]
	if !ok {
		f = &plFile{}
		p.cur[name] = f
		p.names[f] = name
		if !p.frozen {
			p.issued[name] = f
		}
	}
	return &plHandle{fs: p, f: f}, nil
}

// Exists implements FS.
func (p *PowerLoss) Exists(name string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.cur[name]
	return ok
}

// Rename implements FS (atomic and durable, like OS.Rename).
func (p *PowerLoss) Rename(oldName, newName string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	f, ok := p.cur[oldName]
	if !ok {
		return os.ErrNotExist
	}
	delete(p.cur, oldName)
	p.cur[newName] = f
	p.names[f] = newName
	if p.tick() {
		delete(p.issued, oldName)
		p.issued[newName] = f
		delete(p.durable, oldName)
		p.durable[newName] = f
	}
	return nil
}

// Remove implements FS (volatile until SyncDir).
func (p *PowerLoss) Remove(name string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.cur[name]; !ok {
		return os.ErrNotExist
	}
	delete(p.cur, name)
	if !p.frozen {
		delete(p.issued, name)
	}
	return nil
}

// SyncDir implements FS: the current namespace becomes durable.
func (p *PowerLoss) SyncDir(string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.tick() {
		return nil
	}
	p.durable = make(map[string]*plFile, len(p.issued))
	for n, f := range p.issued {
		p.durable[n] = f
	}
	return nil
}

// Crash simulates power loss followed by a restart: volatile state is
// discarded according to mode and the frozen flag is cleared.
func (p *PowerLoss) Crash(mode CrashMode) {
	p.mu.Lock()
	defer p.mu.Unlock()
	names := p.durable
	if mode == CrashAllWrites {
		names = p.issued
	}
	next := map[string]*plFile{}
	for name, f := range names {
		torn := strings.HasSuffix(name, p.torn)
		nd := append([]byte(nil), f.durable...)
		for _, o := range f.pending {
			keep := mode == CrashAllWrites || (mode == CrashRandom && p.rng.Intn(2) == 0)
			if !keep {
				continue
			}
			if torn && mode == CrashRandom && !o.trunc && len(o.data) > 1 && p.rng.Intn(3) == 0 {
				o.data = o.data[:p.rng.Intn(len(o.data))]
			}
			nd = applyOp(nd, o)
		}
		nf := &plFile{durable: nd, cur: append([]byte(nil), nd...)}
		next[name] = nf
		p.names[nf] = name
	}
	p.cur = next
	p.durable = make(map[string]*plFile, len(next))
	p.issued = make(map[string]*plFile, len(next))
	for n, f := range next {
		p.durable[n] = f
		p.issued[n] = f
	}
	p.frozen = false
	p.freezeAt = -1
}

type plHandle struct {
	fs *PowerLoss
	f  *plFile
}

func (h *plHandle) ReadAt(b []byte, off int64) (int, error) {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if len(b) == 0 {
		return 0, nil
	}
	if off >= int64(len(h.f.cur)) {
		return 0, io.EOF
	}
	n := copy(b, h.f.cur[off:])
	if n < len(b) {
		return n, io.EOF
	}
	return n, nil
}

func (h *plHandle) WriteAt(b []byte, off int64) (int, error) {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	o := plOp{off: off, data: append([]byte(nil), b...)}
	h.f.cur = applyOp(h.f.cur, o)
	if h.fs.tick() {
		h.f.pending = append(h.f.pending, o)
	}
	return len(b), nil
}

func (h *plHandle) Truncate(size int64) error {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	o := plOp{trunc: true, off: size}
	h.f.cur = applyOp(h.f.cur, o)
	if h.fs.tick() {
		h.f.pending = append(h.f.pending, o)
	}
	return nil
}

func (h *plHandle) Sync() error {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if h.fs.failSync != nil {
		if err := h.fs.failSync(h.fs.names[h.f]); err != nil {
			return err
		}
	}
	if !h.fs.tick() {
		return nil // power is already gone: the caller believes it synced
	}
	for _, o := range h.f.pending {
		h.f.durable = applyOp(h.f.durable, o)
	}
	h.f.pending = nil
	h.fs.syncs++
	return nil
}

func (h *plHandle) Size() (int64, error) {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	return int64(len(h.f.cur)), nil
}

func (h *plHandle) Close() error { return nil }
