//go:build linux

package fuseplat

import (
	"context"
	"errors"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	rclonefs "github.com/rclone/rclone/fs"
	"golang.org/x/sys/unix"
)

// Extended attribute names exposed on the Linux FUSE mountpoint.
const (
	XattrStatus   = "user.rclone.status"
	XattrPin      = "user.rclone.pin"
	XattrOnDisk   = "user.rclone.ondisk"
	XattrHydrated = "user.rclone.hydrated"
	XattrAction   = "user.rclone.action"

	defaultAttrTimeout  = 10 * time.Second
	defaultEntryTimeout = 10 * time.Second
)

type ondemandFS struct {
	platform  *Platform
	store     *LocalStore
	mountPath string
	uid       uint32
	gid       uint32

	nodesMu sync.RWMutex
	nodes   map[uint64]*ondemandNode

	invMu       sync.Mutex
	invCh       chan InvalidateEvent
	invOverflow atomic.Bool
	invWake     chan struct{}
	invClosed   bool
	invDone     chan struct{}

	bgCtx    context.Context
	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup
}

func mountFUSE(_ context.Context, mountPath string, p *Platform, store *LocalStore) (func() error, error) {
	bgCtx, bgCancel := context.WithCancel(context.Background())
	fsys := &ondemandFS{
		platform:  p,
		store:     store,
		mountPath: mountPath,
		uid:       uint32(os.Getuid()),
		gid:       uint32(os.Getgid()),
		nodes:     make(map[uint64]*ondemandNode),
		invCh:     make(chan InvalidateEvent, 1024),
		invWake:   make(chan struct{}, 1),
		invDone:   make(chan struct{}),
		bgCtx:     bgCtx,
		bgCancel:  bgCancel,
	}
	root := &ondemandNode{
		fsys: fsys,
		ino:  rootIno,
	}

	entryTimeout := defaultEntryTimeout
	attrTimeout := defaultAttrTimeout
	var rawOpts []string
	if p.opts.AllowOther {
		// Enforce kernel permission checks whenever allow_other exposes the mount to other users.
		rawOpts = append(rawOpts, "default_permissions")
	}
	opts := &fs.Options{
		EntryTimeout: &entryTimeout,
		AttrTimeout:  &attrTimeout,
		UID:          fsys.uid,
		GID:          fsys.gid,
		MountOptions: fuse.MountOptions{
			AllowOther:           p.opts.AllowOther,
			Options:              rawOpts,
			FsName:               "rclone-ondemand",
			Name:                 "rclone.ondemand",
			DisableXAttrs:        false,
			IgnoreSecurityLabels: true,
			Debug:                p.opts.DebugFUSE,
			MaxWrite:             1024 * 1024,
			DisableReadDirPlus:   true,
		},
	}

	server, err := fs.Mount(mountPath, root, opts)
	if err != nil {
		bgCancel()
		return nil, err
	}
	if err := server.WaitMount(); err != nil {
		bgCancel()
		_ = server.Unmount()
		return nil, err
	}

	fsys.nodesMu.Lock()
	fsys.nodes[rootIno] = root
	fsys.nodesMu.Unlock()

	go fsys.runInvalidations()
	store.SetInvalidateHandler(fsys.enqueueInvalidate)

	var once sync.Once
	unmount := func() error {
		var uerr error
		once.Do(func() {
			bgCancel()
			store.SetInvalidateHandler(nil)
			fsys.stopInvalidations()
			uerr = server.Unmount()
			if uerr != nil {
				rclonefs.Debugf(nil, "ondemand fuse unmount %s: %v", mountPath, uerr)
			}
			server.Wait()
			fsys.bgWG.Wait()
		})
		return uerr
	}
	return unmount, nil
}

func (f *ondemandFS) enqueueInvalidate(ev InvalidateEvent) {
	f.invMu.Lock()
	if !f.invClosed {
		select {
		case f.invCh <- ev:
		default:
			// Never silently drop invalidations: mark overflow so the worker sweeps all known nodes.
			f.invOverflow.Store(true)
			select {
			case f.invWake <- struct{}{}:
			default:
			}
		}
	}
	f.invMu.Unlock()
}

func (f *ondemandFS) stopInvalidations() {
	f.invMu.Lock()
	if !f.invClosed {
		f.invClosed = true
		close(f.invCh)
	}
	f.invMu.Unlock()
	<-f.invDone
}

func (f *ondemandFS) runInvalidations() {
	defer close(f.invDone)
	for {
		if f.invOverflow.Swap(false) {
			f.invalidateAllNodes()
		}
		select {
		case ev, ok := <-f.invCh:
			if !ok {
				return
			}
			f.dispatchInvalidate(ev)
		case <-f.invWake:
			if f.invOverflow.Swap(false) {
				f.invalidateAllNodes()
			}
		}
	}
}

func (f *ondemandFS) dispatchInvalidate(ev InvalidateEvent) {
	switch ev.Kind {
	case InvalidateEntry:
		if parent := f.getNode(ev.ParentIno); parent != nil && ev.Name != "" {
			_ = parent.NotifyEntry(ev.Name)
		}
	case InvalidateDelete:
		parent := f.getNode(ev.ParentIno)
		child := f.getNode(ev.ChildIno)
		if parent != nil && ev.Name != "" {
			if child != nil {
				_ = parent.NotifyDelete(ev.Name, &child.Inode)
			} else {
				_ = parent.NotifyEntry(ev.Name)
			}
		}
	case InvalidateContent:
		if node := f.getNode(ev.ChildIno); node != nil {
			_ = node.NotifyContent(0, 0)
		}
	}
}

func (f *ondemandFS) invalidateAllNodes() {
	f.nodesMu.RLock()
	snapshot := make([]*ondemandNode, 0, len(f.nodes))
	for _, n := range f.nodes {
		snapshot = append(snapshot, n)
	}
	f.nodesMu.RUnlock()

	for _, n := range snapshot {
		if n.ino == rootIno {
			continue
		}
		_ = n.NotifyContent(0, 0)
		if it, ok := f.store.GetByIno(n.ino); ok && it.ParentIno != 0 && it.Name != "" {
			if parent := f.getNode(it.ParentIno); parent != nil {
				_ = parent.NotifyEntry(it.Name)
			}
		}
	}
}

func (f *ondemandFS) getNode(ino uint64) *ondemandNode {
	f.nodesMu.RLock()
	n := f.nodes[ino]
	f.nodesMu.RUnlock()
	return n
}

func (f *ondemandFS) registerNode(n *ondemandNode) {
	f.nodesMu.Lock()
	f.nodes[n.ino] = n
	f.nodesMu.Unlock()
}

func (f *ondemandFS) unregisterNode(n *ondemandNode) {
	f.nodesMu.Lock()
	if f.nodes[n.ino] == n {
		delete(f.nodes, n.ino)
	}
	f.nodesMu.Unlock()
}

func (f *ondemandFS) fillAttr(it Item, out *fuse.Attr) {
	out.Ino = it.Ino
	out.Owner.Uid = f.uid
	out.Owner.Gid = f.gid
	perm := it.Mode & 0o7777
	switch {
	case it.IsDir:
		if perm == 0 {
			perm = defaultDirMode
		}
		out.Mode = syscall.S_IFDIR | perm
		out.Nlink = 2
		out.Size = 4096
		out.Blocks = 8
	case it.IsSymlink:
		if perm == 0 {
			perm = defaultSymlinkMode
		}
		out.Mode = syscall.S_IFLNK | perm
		out.Nlink = 1
		out.Size = uint64(len(it.LinkTarget))
		out.Blocks = 0
	default:
		if perm == 0 {
			perm = defaultFileMode
		}
		out.Mode = syscall.S_IFREG | perm
		out.Nlink = 1
		out.Size = uint64(max(it.Size, 0))
		onDisk := it.Entry().OnDisk
		out.Blocks = uint64(max(onDisk, 0)+511) / 512
	}
	out.Blksize = 4096
	if it.ModTimeNS > 0 {
		t := time.Unix(0, it.ModTimeNS)
		sec := uint64(t.Unix())
		nsec := uint32(t.Nanosecond())
		out.Atime, out.Atimensec = sec, nsec
		out.Mtime, out.Mtimensec = sec, nsec
		out.Ctime, out.Ctimensec = sec, nsec
	}
}

func (f *ondemandFS) stableAttr(it Item) fs.StableAttr {
	mode := uint32(syscall.S_IFREG)
	if it.IsDir {
		mode = syscall.S_IFDIR
	} else if it.IsSymlink {
		mode = syscall.S_IFLNK
	}
	return fs.StableAttr{
		Mode: mode,
		Ino:  it.Ino,
	}
}

func toErrno(err error) syscall.Errno {
	if err == nil {
		return 0
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		return errno
	}
	switch {
	case errors.Is(err, os.ErrNotExist):
		return syscall.ENOENT
	case errors.Is(err, os.ErrExist):
		return syscall.EEXIST
	case errors.Is(err, errNotDir):
		return syscall.ENOTDIR
	case errors.Is(err, errIsDir):
		return syscall.EISDIR
	case errors.Is(err, errNotEmpty):
		return syscall.ENOTEMPTY
	case errors.Is(err, errInvalid):
		return syscall.EINVAL
	case errors.Is(err, replica.ErrDirty):
		return syscall.EPERM
	case errors.Is(err, replica.ErrBusy):
		return syscall.EBUSY
	case errors.Is(err, context.Canceled):
		return syscall.EINTR
	default:
		return syscall.EIO
	}
}

type ondemandNode struct {
	fs.Inode
	fsys *ondemandFS
	ino  uint64
}

var (
	_ fs.NodeOnAdder         = (*ondemandNode)(nil)
	_ fs.NodeOnForgetter     = (*ondemandNode)(nil)
	_ fs.NodeStatfser        = (*ondemandNode)(nil)
	_ fs.NodeLookuper        = (*ondemandNode)(nil)
	_ fs.NodeGetattrer       = (*ondemandNode)(nil)
	_ fs.NodeSetattrer       = (*ondemandNode)(nil)
	_ fs.NodeReaddirer       = (*ondemandNode)(nil)
	_ fs.NodeMkdirer         = (*ondemandNode)(nil)
	_ fs.NodeRmdirer         = (*ondemandNode)(nil)
	_ fs.NodeUnlinker        = (*ondemandNode)(nil)
	_ fs.NodeCreater         = (*ondemandNode)(nil)
	_ fs.NodeOpener          = (*ondemandNode)(nil)
	_ fs.NodeRenamer         = (*ondemandNode)(nil)
	_ fs.NodeSymlinker       = (*ondemandNode)(nil)
	_ fs.NodeReadlinker      = (*ondemandNode)(nil)
	_ fs.NodeLinker          = (*ondemandNode)(nil)
	_ fs.NodeMknoder         = (*ondemandNode)(nil)
	_ fs.NodeCopyFileRanger  = (*ondemandNode)(nil)
	_ fs.NodeGetxattrer      = (*ondemandNode)(nil)
	_ fs.NodeListxattrer     = (*ondemandNode)(nil)
	_ fs.NodeSetxattrer      = (*ondemandNode)(nil)
	_ fs.NodeRemovexattrer   = (*ondemandNode)(nil)
)

func (n *ondemandNode) OnAdd(_ context.Context) {
	n.fsys.registerNode(n)
}

func (n *ondemandNode) OnForget() {
	n.fsys.unregisterNode(n)
	n.fsys.platform.hydrator.clearIno(n.ino)
}

func (n *ondemandNode) Statfs(_ context.Context, out *fuse.StatfsOut) syscall.Errno {
	var st unix.Statfs_t
	if err := unix.Statfs(n.fsys.store.dataDir, &st); err != nil {
		out.Bsize = 4096
		out.Frsize = 4096
		out.NameLen = 255
		return 0
	}
	out.Blocks = st.Blocks
	out.Bfree = st.Bfree
	out.Bavail = st.Bavail
	out.Files = st.Files
	out.Ffree = st.Ffree
	out.Bsize = uint32(st.Bsize)
	out.Frsize = uint32(st.Frsize)
	out.NameLen = 255
	return 0
}

func (n *ondemandNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	child, ok := n.fsys.store.LookupChild(n.ino, name)
	if !ok {
		return nil, syscall.ENOENT
	}
	n.fsys.fillAttr(child, &out.Attr)
	node := &ondemandNode{fsys: n.fsys, ino: child.Ino}
	return n.NewInode(ctx, node, n.fsys.stableAttr(child)), 0
}

func (n *ondemandNode) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	it, ok := n.fsys.store.GetByIno(n.ino)
	if !ok {
		return syscall.ENOENT
	}
	n.fsys.fillAttr(it, &out.Attr)
	return 0
}

func (n *ondemandNode) Setattr(ctx context.Context, _ fs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	it, ok := n.fsys.store.GetByIno(n.ino)
	if !ok {
		return syscall.ENOENT
	}

	var watchRel string
	if sz, hasSize := in.GetSize(); hasSize {
		if it.IsDir {
			return syscall.EISDIR
		}
		if it.IsSymlink {
			return syscall.EINVAL
		}
		newSize := int64(sz)
		lk := n.fsys.store.FileLock(n.ino)
		lk.Lock()
		cur, ok := n.fsys.store.GetByIno(n.ino)
		if !ok {
			lk.Unlock()
			return syscall.ENOENT
		}
		// Truncating a dehydrated/partial file to 0 works completely offline without fetching old bytes.
		if newSize > 0 && cur.IsPlaceholder {
			needHydrate := min(cur.Size, newSize)
			if needHydrate > 0 && !cur.Ranges.Contains(0, needHydrate) {
				var err error
				cur, err = n.fsys.platform.ensureRangeLocked(ctx, n.fsys.store, n.ino, 0, needHydrate)
				if err != nil {
					lk.Unlock()
					return toErrno(err)
				}
			}
		}
		fileID, _, err := n.fsys.store.PrepareWriteBackingLocked(n.ino, newSize == 0)
		if err != nil {
			lk.Unlock()
			return toErrno(err)
		}
		if newSize == 0 {
			_ = os.Remove(n.fsys.store.DataPath(fileID))
		} else {
			bf, err := n.fsys.store.EnsureBackingFile(fileID, newSize)
			if err != nil {
				lk.Unlock()
				return toErrno(err)
			}
			_ = bf.Close()
		}
		it, err = n.fsys.store.MarkWritten(n.ino, newSize, time.Now().UTC())
		lk.Unlock()
		if err != nil {
			return toErrno(err)
		}
		watchRel = it.RelPath
	}

	var modePtr *uint32
	if m, ok := in.GetMode(); ok {
		modePtr = &m
	}
	var mtimePtr *time.Time
	if mt, ok := in.GetMTime(); ok {
		t := mt.UTC()
		mtimePtr = &t
	}
	if modePtr != nil || mtimePtr != nil {
		updated, mtimeChanged, err := n.fsys.store.UpdateMetaFromFUSE(n.ino, modePtr, mtimePtr)
		if err != nil {
			return toErrno(err)
		}
		it = updated
		if mtimeChanged {
			watchRel = it.RelPath
		}
	}

	if watchRel != "" {
		n.fsys.platform.emitWatch(watchRel)
	}
	n.fsys.fillAttr(it, &out.Attr)
	return 0
}

func (n *ondemandNode) Readdir(_ context.Context) (fs.DirStream, syscall.Errno) {
	children, ok := n.fsys.store.ListChildren(n.ino)
	if !ok {
		return nil, syscall.ENOTDIR
	}
	entries := make([]fuse.DirEntry, 0, len(children))
	for _, c := range children {
		mode := uint32(syscall.S_IFREG)
		if c.IsDir {
			mode = syscall.S_IFDIR
		} else if c.IsSymlink {
			mode = syscall.S_IFLNK
		}
		entries = append(entries, fuse.DirEntry{
			Mode: mode,
			Name: c.Name,
			Ino:  c.Ino,
		})
	}
	return fs.NewListDirStream(entries), 0
}

func (n *ondemandNode) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	it, err := n.fsys.store.CreateLocal(n.ino, name, true, mode)
	if err != nil {
		return nil, toErrno(err)
	}
	n.fsys.platform.emitWatch(it.RelPath)
	n.fsys.fillAttr(it, &out.Attr)
	child := &ondemandNode{fsys: n.fsys, ino: it.Ino}
	return n.NewInode(ctx, child, n.fsys.stableAttr(it)), 0
}

func (n *ondemandNode) Rmdir(_ context.Context, name string) syscall.Errno {
	rel, err := n.fsys.store.UnlinkLocal(n.ino, name, true)
	if err != nil {
		return toErrno(err)
	}
	n.fsys.platform.emitWatch(rel)
	return 0
}

func (n *ondemandNode) Unlink(_ context.Context, name string) syscall.Errno {
	rel, err := n.fsys.store.UnlinkLocal(n.ino, name, false)
	if err != nil {
		return toErrno(err)
	}
	n.fsys.platform.emitWatch(rel)
	return 0
}

func (n *ondemandNode) Symlink(ctx context.Context, target, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	it, err := n.fsys.store.CreateSymlinkLocal(n.ino, name, target)
	if err != nil {
		return nil, toErrno(err)
	}
	n.fsys.platform.emitWatch(it.RelPath)
	n.fsys.fillAttr(it, &out.Attr)
	child := &ondemandNode{fsys: n.fsys, ino: it.Ino}
	return n.NewInode(ctx, child, n.fsys.stableAttr(it)), 0
}

func (n *ondemandNode) Readlink(_ context.Context) ([]byte, syscall.Errno) {
	it, ok := n.fsys.store.GetByIno(n.ino)
	if !ok {
		return nil, syscall.ENOENT
	}
	if !it.IsSymlink {
		return nil, syscall.EINVAL
	}
	return []byte(it.LinkTarget), 0
}

func (n *ondemandNode) Link(_ context.Context, _ fs.InodeEmbedder, _ string, _ *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	return nil, syscall.ENOTSUP
}

func (n *ondemandNode) Mknod(_ context.Context, _ string, _ uint32, _ uint32, _ *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	return nil, syscall.ENOTSUP
}

func (n *ondemandNode) CopyFileRange(_ context.Context, _ fs.FileHandle, _ uint64, _ *fs.Inode, _ fs.FileHandle, _ uint64, _ uint64, _ uint64) (uint32, syscall.Errno) {
	return 0, syscall.ENOTSUP
}

func isOpenWritable(flags uint32) bool {
	accMode := flags & syscall.O_ACCMODE
	return accMode == syscall.O_WRONLY || accMode == syscall.O_RDWR || (flags&(syscall.O_APPEND|syscall.O_TRUNC)) != 0
}

func (n *ondemandNode) Create(ctx context.Context, name string, flags uint32, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	it, err := n.fsys.store.CreateLocal(n.ino, name, false, mode)
	if err != nil {
		return nil, nil, 0, toErrno(err)
	}
	writable := isOpenWritable(flags)
	n.fsys.store.OpenHandle(it.Ino, writable)
	n.fsys.platform.emitWatch(it.RelPath)
	n.fsys.fillAttr(it, &out.Attr)

	child := &ondemandNode{fsys: n.fsys, ino: it.Ino}
	fh := &ondemandHandle{
		fsys:       n.fsys,
		ino:        it.Ino,
		writable:   writable,
		appendMode: flags&syscall.O_APPEND != 0,
		dirty:      true,
	}
	return n.NewInode(ctx, child, n.fsys.stableAttr(it)), fh, fuse.FOPEN_KEEP_CACHE, 0
}

func (n *ondemandNode) Open(_ context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	it, ok := n.fsys.store.GetByIno(n.ino)
	if !ok {
		return nil, 0, syscall.ENOENT
	}
	if it.IsDir {
		return nil, 0, syscall.EISDIR
	}
	writable := isOpenWritable(flags)
	appendMode := (flags & syscall.O_APPEND) != 0

	// Register handle before O_TRUNC so upload fence observes the writer immediately.
	n.fsys.store.OpenHandle(n.ino, writable)

	var dirty bool
	var fuseFlags uint32 = fuse.FOPEN_KEEP_CACHE
	if flags&syscall.O_TRUNC != 0 {
		fuseFlags = 0
		lk := n.fsys.store.FileLock(n.ino)
		lk.Lock()
		fileID, _, err := n.fsys.store.PrepareWriteBackingLocked(n.ino, true)
		if err != nil {
			lk.Unlock()
			n.fsys.store.CloseHandle(n.ino, writable)
			return nil, 0, toErrno(err)
		}
		_ = os.Remove(n.fsys.store.DataPath(fileID))
		updated, err := n.fsys.store.MarkWritten(n.ino, 0, time.Now().UTC())
		lk.Unlock()
		if err != nil {
			n.fsys.store.CloseHandle(n.ino, writable)
			return nil, 0, toErrno(err)
		}
		dirty = true
		if updated.RelPath != "" {
			n.fsys.platform.emitWatch(updated.RelPath)
		}
	}

	fh := &ondemandHandle{
		fsys:       n.fsys,
		ino:        n.ino,
		writable:   writable,
		appendMode: appendMode,
		dirty:      dirty,
	}
	return fh, fuseFlags, 0
}

func (n *ondemandNode) Rename(_ context.Context, name string, newParent fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	dstNode, ok := newParent.(*ondemandNode)
	if !ok {
		return syscall.EXDEV
	}
	oldRel, newRel, err := n.fsys.store.RenameFromFUSE(n.ino, name, dstNode.ino, newName, flags)
	if err != nil {
		return toErrno(err)
	}
	n.fsys.platform.emitWatch(oldRel, newRel)
	return 0
}

func (n *ondemandNode) xattrValue(it Item, attr string) ([]byte, bool) {
	switch attr {
	case XattrStatus:
		return []byte(it.StatusString()), true
	case XattrPin:
		return []byte(PinString(it.Pin)), true
	case XattrOnDisk:
		return []byte(strconv.FormatInt(it.Entry().OnDisk, 10)), true
	case XattrHydrated:
		return []byte(strconv.FormatBool(it.Entry().IsFullyHydrated())), true
	default:
		return nil, false
	}
}

func (n *ondemandNode) Getxattr(_ context.Context, attr string, dest []byte) (uint32, syscall.Errno) {
	it, ok := n.fsys.store.GetByIno(n.ino)
	if !ok {
		return 0, syscall.ENOENT
	}
	val, exists := n.xattrValue(it, attr)
	if !exists {
		return 0, syscall.ENODATA
	}
	if len(dest) == 0 {
		return uint32(len(val)), 0
	}
	if len(dest) < len(val) {
		return uint32(len(val)), syscall.ERANGE
	}
	copy(dest, val)
	return uint32(len(val)), 0
}

func (n *ondemandNode) Listxattr(_ context.Context, dest []byte) (uint32, syscall.Errno) {
	if _, ok := n.fsys.store.GetByIno(n.ino); !ok {
		return 0, syscall.ENOENT
	}
	names := XattrStatus + "\x00" + XattrPin + "\x00" + XattrOnDisk + "\x00" + XattrHydrated + "\x00"
	if len(dest) == 0 {
		return uint32(len(names)), 0
	}
	if len(dest) < len(names) {
		return uint32(len(names)), syscall.ERANGE
	}
	copy(dest, names)
	return uint32(len(names)), 0
}

func (n *ondemandNode) Setxattr(_ context.Context, attr string, data []byte, _ uint32) syscall.Errno {
	it, ok := n.fsys.store.GetByIno(n.ino)
	if !ok {
		return syscall.ENOENT
	}
	switch attr {
	case XattrPin:
		pin, err := ParsePinString(string(data))
		if err != nil {
			return syscall.EINVAL
		}
		rel, err := n.fsys.store.SetPin(n.ino, pin)
		if err != nil {
			return toErrno(err)
		}
		if rel != "" {
			n.fsys.platform.emitWatch(rel)
		} else {
			n.fsys.platform.emitWatch()
		}
		return 0
	case XattrAction:
		action := strings.ToLower(strings.TrimSpace(string(data)))
		switch action {
		case "dehydrate", "free":
			if it.IsDir {
				return syscall.EISDIR
			}
			return toErrno(n.fsys.store.DehydrateByIno(n.ino))
		case "hydrate":
			if it.IsDir {
				return syscall.EISDIR
			}
			// Dispatch hydration asynchronously so VFS setxattr never blocks for minutes.
			rel := it.RelPath
			n.fsys.bgWG.Add(1)
			go func() {
				defer n.fsys.bgWG.Done()
				if err := n.fsys.platform.Hydrate(n.fsys.bgCtx, n.fsys.mountPath, rel); err != nil {
					rclonefs.Debugf(nil, "ondemand async xattr hydrate %s: %v", rel, err)
				}
			}()
			return 0
		default:
			return syscall.EINVAL
		}
	case XattrStatus, XattrOnDisk, XattrHydrated:
		return syscall.EACCES
	default:
		return syscall.ENOTSUP
	}
}

func (n *ondemandNode) Removexattr(_ context.Context, attr string) syscall.Errno {
	if attr == XattrPin {
		rel, err := n.fsys.store.SetPin(n.ino, replica.PinUnspecified)
		if err != nil {
			return toErrno(err)
		}
		if rel != "" {
			n.fsys.platform.emitWatch(rel)
		}
		return 0
	}
	return syscall.ENOTSUP
}

type ondemandHandle struct {
	fsys       *ondemandFS
	ino        uint64
	writable   bool
	appendMode bool

	mu       sync.Mutex
	dirty    bool
	fd       *os.File
	fdFileID string
	fdRW     bool
}

var (
	_ fs.FileReader      = (*ondemandHandle)(nil)
	_ fs.FileWriter      = (*ondemandHandle)(nil)
	_ fs.FileFlusher     = (*ondemandHandle)(nil)
	_ fs.FileFsyncer     = (*ondemandHandle)(nil)
	_ fs.FileReleaser    = (*ondemandHandle)(nil)
	_ fs.FileAllocater   = (*ondemandHandle)(nil)
)

func (h *ondemandHandle) Allocate(_ context.Context, _ uint64, _ uint64, _ uint32) syscall.Errno {
	return syscall.ENOTSUP
}

func (h *ondemandHandle) closeCachedFDLocked() {
	if h.fd != nil {
		_ = h.fd.Close()
		h.fd = nil
		h.fdFileID = ""
		h.fdRW = false
	}
}

// openCachedFD returns a cached *os.File for fileID, reopening transparently if fileID changed (e.g. CoW fork).
func (h *ondemandHandle) openCachedFD(fileID string, wantRW bool, ensureSize int64) (*os.File, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.fd != nil && h.fdFileID == fileID && (!wantRW || h.fdRW) {
		if wantRW && ensureSize >= 0 {
			if info, err := h.fd.Stat(); err == nil && info.Size() < ensureSize {
				if err := h.fd.Truncate(ensureSize); err != nil {
					return nil, err
				}
			}
		}
		return h.fd, nil
	}
	h.closeCachedFDLocked()

	var f *os.File
	var err error
	if wantRW {
		f, err = h.fsys.store.EnsureBackingFile(fileID, ensureSize)
	} else {
		f, err = os.Open(h.fsys.store.DataPath(fileID))
	}
	if err != nil {
		return nil, err
	}
	h.fd = f
	h.fdFileID = fileID
	h.fdRW = wantRW
	return f, nil
}

func (h *ondemandHandle) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	if len(dest) == 0 || off < 0 {
		return fuse.ReadResultData(nil), 0
	}
	lk := h.fsys.store.FileLock(h.ino)
	for attempt := 0; attempt < 2; attempt++ {
		it, err := h.fsys.platform.ensureRange(ctx, h.ino, off, int64(len(dest)))
		if err != nil {
			return nil, toErrno(err)
		}
		if off >= it.Size || it.Size == 0 {
			return fuse.ReadResultData(nil), 0
		}
		want := min(int64(len(dest)), it.Size-off)

		lk.RLock()
		cur, ok := h.fsys.store.GetByIno(h.ino)
		if !ok {
			lk.RUnlock()
			return nil, syscall.ENOENT
		}
		if off >= cur.Size || cur.Size == 0 {
			lk.RUnlock()
			return fuse.ReadResultData(nil), 0
		}
		want = min(want, cur.Size-off)
		if cur.IsPlaceholder && !cur.Ranges.Contains(off, want) {
			lk.RUnlock()
			continue
		}

		f, err := h.openCachedFD(cur.FileID, false, -1)
		if err != nil {
			lk.RUnlock()
			return nil, toErrno(err)
		}
		n, rerr := f.ReadAt(dest[:want], off)
		lk.RUnlock()
		if rerr != nil && !errors.Is(rerr, io.EOF) {
			return nil, toErrno(rerr)
		}
		return fuse.ReadResultData(dest[:n]), 0
	}
	return nil, syscall.EIO
}

func (h *ondemandHandle) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	if len(data) == 0 {
		return 0, 0
	}
	lk := h.fsys.store.FileLock(h.ino)
	lk.Lock()
	defer lk.Unlock()

	it, ok := h.fsys.store.GetByIno(h.ino)
	if !ok {
		return 0, syscall.ENOENT
	}
	writeOff := off
	if h.appendMode {
		writeOff = it.Size
	}
	// Materialize missing bytes before partial write so we never create a dirty file with unuploadable holes.
	fullOverwrite := writeOff == 0 && int64(len(data)) >= it.Size
	if it.IsPlaceholder && !fullOverwrite && !it.Ranges.IsFull(it.Size) {
		var err error
		it, err = h.fsys.platform.ensureFullLocked(ctx, h.fsys.store, h.ino)
		if err != nil {
			return 0, toErrno(err)
		}
	}

	// Fork via CoW if the backing file is currently sealed by an in-flight upload snapshot.
	fileID, _, err := h.fsys.store.PrepareWriteBackingLocked(h.ino, fullOverwrite)
	if err != nil {
		return 0, toErrno(err)
	}

	newSize := max(it.Size, writeOff+int64(len(data)))
	f, err := h.openCachedFD(fileID, true, newSize)
	if isENOSPC(err) {
		h.fsys.store.EvictLRU(h.fsys.platform.opts.CacheMaxSize, h.fsys.platform.opts.CacheMinFreeSpace, true)
		f, err = h.openCachedFD(fileID, true, newSize)
	}
	if err != nil {
		return 0, toErrno(err)
	}
	n, werr := f.WriteAt(data, writeOff)
	if isENOSPC(werr) {
		h.fsys.store.EvictLRU(h.fsys.platform.opts.CacheMaxSize, h.fsys.platform.opts.CacheMinFreeSpace, true)
		n, werr = f.WriteAt(data, writeOff)
	}
	if werr != nil {
		return uint32(n), toErrno(werr)
	}

	if _, err := h.fsys.store.MarkWritten(h.ino, newSize, time.Now().UTC()); err != nil {
		return uint32(n), toErrno(err)
	}
	h.mu.Lock()
	h.dirty = true
	h.mu.Unlock()
	return uint32(n), 0
}

func (h *ondemandHandle) Flush(_ context.Context) syscall.Errno {
	h.mu.Lock()
	isDirty := h.dirty
	h.mu.Unlock()
	if isDirty {
		if err := h.fsys.store.FlushMeta(); err != nil {
			return toErrno(err)
		}
		if it, ok := h.fsys.store.GetByIno(h.ino); ok && it.RelPath != "" {
			h.fsys.platform.emitWatch(it.RelPath)
		}
	}
	return 0
}

func (h *ondemandHandle) Fsync(_ context.Context, _ uint32) syscall.Errno {
	if err := h.fsys.store.FlushMeta(); err != nil {
		return toErrno(err)
	}
	lk := h.fsys.store.FileLock(h.ino)
	lk.RLock()
	defer lk.RUnlock()

	it, ok := h.fsys.store.GetByIno(h.ino)
	if !ok {
		return 0
	}
	h.mu.Lock()
	fd := h.fd
	same := fd != nil && h.fdFileID == it.FileID
	h.mu.Unlock()
	if same {
		return toErrno(fd.Sync())
	}
	f, err := os.OpenFile(h.fsys.store.DataPath(it.FileID), os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		return 0
	}
	if err != nil {
		return toErrno(err)
	}
	serr := f.Sync()
	_ = f.Close()
	return toErrno(serr)
}

func (h *ondemandHandle) Release(_ context.Context) syscall.Errno {
	h.mu.Lock()
	isDirty := h.dirty
	h.closeCachedFDLocked()
	h.mu.Unlock()

	if isDirty {
		_ = h.fsys.store.FlushMeta()
	}
	h.fsys.store.CloseHandle(h.ino, h.writable)
	if isDirty {
		if it, ok := h.fsys.store.GetByIno(h.ino); ok && it.RelPath != "" {
			h.fsys.platform.emitWatch(it.RelPath)
		}
	}
	return 0
}

func volumeSerial(path string) (uint64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 1, nil
	}
	return uint64(st.Dev), nil
}

// DehydrateLive sends a synchronous dehydrate xattr request to a mounted FUSE ondemand file.
// It returns handled=false when path is not inside a live mounted rclone ondemand root.
func DehydrateLive(path string) (handled bool, err error) {
	buf := make([]byte, 64)
	if _, gerr := unix.Getxattr(path, XattrStatus, buf); gerr != nil {
		return false, nil
	}
	if serr := unix.Setxattr(path, XattrAction, []byte("dehydrate"), 0); serr != nil {
		if errors.Is(serr, syscall.EPERM) || errors.Is(serr, syscall.EACCES) {
			return true, replica.ErrDirty
		}
		if errors.Is(serr, syscall.EBUSY) {
			return true, replica.ErrBusy
		}
		return true, serr
	}
	return true, nil
}
