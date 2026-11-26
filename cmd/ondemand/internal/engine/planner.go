package engine

import (
	"fmt"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/rclone/rclone/cmd/ondemand/internal/remote"
	"github.com/rclone/rclone/cmd/ondemand/internal/replica"
	"github.com/rclone/rclone/fs"
)

// ActionKind identifies one concrete synchronization action produced by Plan.
type ActionKind int

const (
	// ActionCreateLocalPlaceholder projects a remote file or directory locally as a placeholder.
	ActionCreateLocalPlaceholder ActionKind = iota + 1
	// ActionUpdateLocalPlaceholder refreshes a clean local placeholder from an updated remote file.
	ActionUpdateLocalPlaceholder
	// ActionUploadLocal uploads a new or modified local file or creates a remote directory.
	ActionUploadLocal
	// ActionDeleteRemote deletes an unchanged remote file or empty directory removed locally.
	ActionDeleteRemote
	// ActionDeleteLocal removes a clean local file or empty directory removed remotely.
	ActionDeleteLocal
	// ActionMoveRemote propagates a local rename or move to the remote.
	ActionMoveRemote
	// ActionMoveLocal propagates a remote rename or move to the local tree.
	ActionMoveLocal
	// ActionConflictPreserve preserves local data under a conflict name and projects the remote item.
	ActionConflictPreserve
	// ActionConvergeBase records or deletes baseline metadata when both sides already agree.
	ActionConvergeBase
)

// String returns a concise name for the action kind.
func (k ActionKind) String() string {
	switch k {
	case ActionCreateLocalPlaceholder:
		return "placeholder_create"
	case ActionUpdateLocalPlaceholder:
		return "placeholder_update"
	case ActionUploadLocal:
		return "upload"
	case ActionDeleteRemote:
		return "delete_remote"
	case ActionDeleteLocal:
		return "delete_local"
	case ActionMoveRemote:
		return "move_remote"
	case ActionMoveLocal:
		return "move_local"
	case ActionConflictPreserve:
		return "conflict"
	case ActionConvergeBase:
		return "converge"
	default:
		return fmt.Sprintf("action_%d", int(k))
	}
}

// Action is one pure reconciliation instruction produced by Plan.
type Action struct {
	Kind         ActionKind
	RelPath      string
	OldRelPath   string
	ConflictPath string
	IsDir        bool
	Base         *BaseEntry
	Local        *replica.Entry
	Remote       *remote.Entry
	DeleteBase   bool
}

// ConflictName returns a deterministic conflict copy path for relPath.
func ConflictName(relPath, stamp string) string {
	relPath = NormalizeRelPath(relPath)
	dir := path.Dir(relPath)
	base := path.Base(relPath)
	ext := path.Ext(base)
	stem := strings.TrimSuffix(base, ext)
	if idx := strings.Index(stem, " (conflict "); idx >= 0 {
		stem = stem[:idx]
	}
	name := fmt.Sprintf("%s (conflict %s)%s", stem, stamp, ext)
	if dir == "." || dir == "" {
		return name
	}
	return dir + "/" + name
}

// PlanOptions configures one pure three-way planning pass.
type PlanOptions struct {
	Precision       time.Duration
	Resync          bool
	ResyncSizeOnly  bool
	CanDirMove      bool
	CaseInsensitive bool
	Now             time.Time
}

// Plan computes an ordered list of synchronization actions from base, local, and remote snapshots.
// It performs no I/O and is safe to test deterministically.
func Plan(
	base map[string]BaseEntry,
	local map[string]replica.Entry,
	rem map[string]remote.Entry,
	opts PlanOptions,
) []Action {
	foldCase := replica.LocalCaseInsensitive() || opts.CaseInsensitive
	pathKey := func(p string) string {
		return PathKeyWithFold(p, foldCase)
	}
	precision := opts.Precision
	if precision <= 0 {
		precision = time.Second
	}
	resync := opts.Resync
	stamp := opts.Now.UTC().Format("20060102-150405")
	handled := make(map[string]bool)
	var actions []Action

	// 1. Detect unambiguous single-side renames via FileID / RemoteID before per-path diffing.
	if !resync {
		localByID := make(map[string]replica.Entry)
		for k, l := range local {
			if _, inBase := base[k]; !inBase && l.FileID != "" {
				localByID[l.FileID] = l
			}
		}
		remoteByID := make(map[string]remote.Entry)
		for k, r := range rem {
			if _, inBase := base[k]; !inBase && r.ID != "" {
				remoteByID[r.ID] = r
			}
		}

		// Detect clean local directory renames shallowest-first when the remote supports DirMove.
		if opts.CanDirMove {
			var dirKeys []string
			for k, b := range base {
				if b.IsDir && b.LocalFileID != "" {
					dirKeys = append(dirKeys, k)
				}
			}
			sort.Slice(dirKeys, func(i, j int) bool {
				di, dj := pathDepth(dirKeys[i]), pathDepth(dirKeys[j])
				if di != dj {
					return di < dj
				}
				return dirKeys[i] < dirKeys[j]
			})
			for _, oldKey := range dirKeys {
				if handled[oldKey] {
					continue
				}
				b := base[oldKey]
				_, hasLocal := local[oldKey]
				rOld, hasRemote := rem[oldKey]
				if hasLocal || !hasRemote || !rOld.IsDir {
					continue
				}
				lNew, ok := localByID[b.LocalFileID]
				if !ok || !lNew.IsDir {
					continue
				}
				newKey := pathKey(lNew.RelPath)
				if handled[newKey] {
					continue
				}
				if _, clashRem := rem[newKey]; clashRem {
					continue
				}
				oldPrefix := oldKey + "/"
				newPrefix := newKey + "/"
				conflict := false
				for rk, rv := range rem {
					if strings.HasPrefix(rk, newPrefix) {
						conflict = true
						break
					}
					if strings.HasPrefix(rk, oldPrefix) {
						bc, inBase := base[rk]
						if !inBase || remoteChanged(bc, rv, precision) {
							conflict = true
							break
						}
					}
				}
				if conflict {
					continue
				}
				bc, lc, rc := b, lNew, rOld
				actions = append(actions, Action{
					Kind:       ActionMoveRemote,
					OldRelPath: b.RelPath,
					RelPath:    lNew.RelPath,
					IsDir:      true,
					Base:       &bc,
					Local:      &lc,
					Remote:     &rc,
				})
				handled[oldKey] = true
				handled[newKey] = true
				for bk, bChild := range base {
					if !strings.HasPrefix(bk, oldPrefix) {
						continue
					}
					movedKey := newPrefix + bk[len(oldPrefix):]
					handled[bk] = true
					if lChild, hasMoved := local[movedKey]; hasMoved && !localChanged(bChild, lChild) {
						handled[movedKey] = true
					}
				}
			}
		}

		for oldKey, b := range base {
			if handled[oldKey] {
				continue
			}
			_, hasLocal := local[oldKey]
			rOld, hasRemote := rem[oldKey]
			// Local rename: missing at oldKey locally, remote unchanged at oldKey, same FileID at newKey.
			if !hasLocal && hasRemote && !b.IsDir && b.LocalFileID != "" && !remoteChanged(b, rOld, precision) {
				if lNew, ok := localByID[b.LocalFileID]; ok && !lNew.IsDir {
					newKey := pathKey(lNew.RelPath)
					if _, clashRem := rem[newKey]; !clashRem && !handled[newKey] {
						bc, lc, rc := b, lNew, rOld
						actions = append(actions, Action{
							Kind:       ActionMoveRemote,
							OldRelPath: b.RelPath,
							RelPath:    lNew.RelPath,
							Base:       &bc,
							Local:      &lc,
							Remote:     &rc,
						})
						handled[oldKey] = true
						handled[newKey] = true
						continue
					}
				}
			}
			// Remote rename: missing at oldKey remotely, local clean at oldKey, same RemoteID at newKey.
			lOld, hasLocalOld := local[oldKey]
			if hasLocalOld && !hasRemote && !b.IsDir && b.RemoteID != "" && !localChanged(b, lOld) {
				if rNew, ok := remoteByID[b.RemoteID]; ok && !rNew.IsDir {
					newKey := pathKey(rNew.RelPath)
					if _, clashLoc := local[newKey]; !clashLoc && !handled[newKey] {
						bc, lc, rc := b, lOld, rNew
						actions = append(actions, Action{
							Kind:       ActionMoveLocal,
							OldRelPath: b.RelPath,
							RelPath:    rNew.RelPath,
							Base:       &bc,
							Local:      &lc,
							Remote:     &rc,
						})
						handled[oldKey] = true
						handled[newKey] = true
						continue
					}
				}
			}
		}
	}

	// 2. Collect all remaining path keys across base, local, and remote.
	allKeys := make(map[string]struct{}, len(base)+len(local)+len(rem))
	if !resync {
		for k := range base {
			if !handled[k] {
				allKeys[k] = struct{}{}
			}
		}
	}
	for k := range local {
		if !handled[k] {
			allKeys[k] = struct{}{}
		}
	}
	for k := range rem {
		if !handled[k] {
			allKeys[k] = struct{}{}
		}
	}

	// Track prefixes that still have live children so we never emit destructive directory deletes
	// when the opposite side created or edited descendants inside that directory.
	liveLocalDirs := make(map[string]bool)
	liveRemoteDirs := make(map[string]bool)
	for k := range allKeys {
		b, hasB := base[k]
		if resync {
			hasB = false
		}
		l, hasL := local[k]
		r, hasR := rem[k]

		if hasL && ((!hasB && !(resync && l.IsPlaceholder && l.IsClean())) || (hasB && localChanged(b, l))) {
			markAncestors(liveLocalDirs, k)
		}
		if hasR && (!hasB || remoteChanged(b, r, precision)) {
			markAncestors(liveRemoteDirs, k)
		}
	}

	// 3. Decide per-path action.
	for k := range allKeys {
		b, hasB := base[k]
		if resync {
			hasB = false
		}
		l, hasL := local[k]
		r, hasR := rem[k]

		switch {
		case !hasB && !hasL && hasR:
			// New remote item.
			rc := r
			actions = append(actions, Action{
				Kind:    ActionCreateLocalPlaceholder,
				RelPath: r.RelPath,
				IsDir:   r.IsDir,
				Remote:  &rc,
			})

		case !hasB && hasL && !hasR:
			lc := l
			if resync && l.IsPlaceholder && l.IsClean() && (!l.IsDir || !liveLocalDirs[k]) {
				// Clean placeholder from a prior sync whose remote counterpart was deleted.
				actions = append(actions, Action{
					Kind:    ActionDeleteLocal,
					RelPath: l.RelPath,
					IsDir:   l.IsDir,
					Local:   &lc,
				})
			} else {
				// New local item (or directory holding unsynced local changes).
				actions = append(actions, Action{
					Kind:    ActionUploadLocal,
					RelPath: l.RelPath,
					IsDir:   l.IsDir,
					Local:   &lc,
				})
			}

		case !hasB && hasL && hasR:
			// Both sides have an item with no baseline (first sync, resync, or independent create).
			lc, rc := l, r
			if l.IsDir && r.IsDir {
				actions = append(actions, Action{
					Kind:    ActionConvergeBase,
					RelPath: r.RelPath,
					IsDir:   true,
					Local:   &lc,
					Remote:  &rc,
				})
			} else if !l.IsDir && !r.IsDir && resync && l.IsPlaceholder && l.IsClean() {
				// Clean placeholder from a prior sync: never create a spurious conflict.
				// Hydrated same-size files are checked for content equality during execution
				// before dehydrating; dehydrated or differing-size placeholders refresh directly.
				if opts.ResyncSizeOnly && l.Size == r.Size && l.IsFullyHydrated() {
					actions = append(actions, Action{
						Kind:    ActionConvergeBase,
						RelPath: r.RelPath,
						Local:   &lc,
						Remote:  &rc,
					})
				} else {
					actions = append(actions, Action{
						Kind:    ActionUpdateLocalPlaceholder,
						RelPath: r.RelPath,
						Local:   &lc,
						Remote:  &rc,
					})
				}
			} else if !l.IsDir && !r.IsDir && ((opts.Resync && opts.ResyncSizeOnly && l.Size == r.Size && l.IsFullyHydrated()) || entriesLikelyEqual(l, r, precision)) {
				actions = append(actions, Action{
					Kind:    ActionConvergeBase,
					RelPath: r.RelPath,
					Local:   &lc,
					Remote:  &rc,
				})
			} else {
				actions = append(actions, Action{
					Kind:         ActionConflictPreserve,
					RelPath:      r.RelPath,
					ConflictPath: ConflictName(l.RelPath, stamp),
					IsDir:        r.IsDir,
					Local:        &lc,
					Remote:       &rc,
				})
			}

		case hasB && !hasL && !hasR:
			// Both sides deleted; prune baseline.
			bc := b
			actions = append(actions, Action{
				Kind:       ActionConvergeBase,
				RelPath:    b.RelPath,
				IsDir:      b.IsDir,
				Base:       &bc,
				DeleteBase: true,
			})

		case hasB && !hasL && hasR:
			// Local deleted; check whether remote changed or has live children.
			bc, rc := b, r
			if remoteChanged(b, r, precision) || (r.IsDir && liveRemoteDirs[k]) {
				// Edit/new child wins over deletion: restore placeholder from remote.
				actions = append(actions, Action{
					Kind:    ActionCreateLocalPlaceholder,
					RelPath: r.RelPath,
					IsDir:   r.IsDir,
					Base:    &bc,
					Remote:  &rc,
				})
			} else {
				actions = append(actions, Action{
					Kind:    ActionDeleteRemote,
					RelPath: r.RelPath,
					IsDir:   r.IsDir,
					Base:    &bc,
					Remote:  &rc,
				})
			}

		case hasB && hasL && !hasR:
			// Remote deleted; check whether local changed or has live children.
			bc, lc := b, l
			if localChanged(b, l) || (l.IsDir && liveLocalDirs[k]) {
				// Local edit/new child wins over remote deletion: re-upload.
				actions = append(actions, Action{
					Kind:    ActionUploadLocal,
					RelPath: l.RelPath,
					IsDir:   l.IsDir,
					Base:    &bc,
					Local:   &lc,
				})
			} else {
				actions = append(actions, Action{
					Kind:    ActionDeleteLocal,
					RelPath: l.RelPath,
					IsDir:   l.IsDir,
					Base:    &bc,
					Local:   &lc,
				})
			}

		case hasB && hasL && hasR:
			// Present on all three views.
			locChg := localChanged(b, l)
			remChg := remoteChanged(b, r, precision)
			if !locChg && !remChg {
				continue
			}
			bc, lc, rc := b, l, r
			switch {
			case !locChg && remChg:
				if l.IsDir != r.IsDir {
					actions = append(actions, Action{
						Kind:         ActionConflictPreserve,
						RelPath:      r.RelPath,
						ConflictPath: ConflictName(l.RelPath, stamp),
						IsDir:        r.IsDir,
						Base:         &bc,
						Local:        &lc,
						Remote:       &rc,
					})
				} else if !r.IsDir {
					actions = append(actions, Action{
						Kind:    ActionUpdateLocalPlaceholder,
						RelPath: r.RelPath,
						Base:    &bc,
						Local:   &lc,
						Remote:  &rc,
					})
				}
			case locChg && !remChg:
				if l.IsDir != r.IsDir {
					actions = append(actions, Action{
						Kind:         ActionConflictPreserve,
						RelPath:      r.RelPath,
						ConflictPath: ConflictName(l.RelPath, stamp),
						IsDir:        r.IsDir,
						Base:         &bc,
						Local:        &lc,
						Remote:       &rc,
					})
				} else if !l.IsDir {
					actions = append(actions, Action{
						Kind:    ActionUploadLocal,
						RelPath: l.RelPath,
						Base:    &bc,
						Local:   &lc,
						Remote:  &rc,
					})
				}
			default:
				// Both sides changed.
				if !l.IsDir && !r.IsDir && entriesLikelyEqual(l, r, precision) {
					actions = append(actions, Action{
						Kind:    ActionConvergeBase,
						RelPath: r.RelPath,
						Base:    &bc,
						Local:   &lc,
						Remote:  &rc,
					})
				} else {
					actions = append(actions, Action{
						Kind:         ActionConflictPreserve,
						RelPath:      r.RelPath,
						ConflictPath: ConflictName(l.RelPath, stamp),
						IsDir:        r.IsDir,
						Base:         &bc,
						Local:        &lc,
						Remote:       &rc,
					})
				}
			}
		}
	}

	sortActions(actions)
	return actions
}

func localChanged(b BaseEntry, l replica.Entry) bool {
	if b.IsDir != l.IsDir || b.IsSymlink != l.IsSymlink {
		return true
	}
	if b.IsDir {
		return false
	}
	if l.IsPlaceholder && l.IsClean() && l.FileID == b.LocalFileID && l.Identity == b.Identity && l.Size == b.Size {
		if l.IsSymlink && b.LinkTarget != "" && b.LinkTarget != l.LinkTarget {
			return true
		}
		return false
	}
	return true
}

func remoteChanged(b BaseEntry, r remote.Entry, precision time.Duration) bool {
	if b.IsDir != r.IsDir || b.IsSymlink != r.IsSymlink {
		return true
	}
	if b.IsDir {
		return false
	}
	if b.RemoteRev != "" && r.Rev != "" {
		return b.RemoteRev != r.Rev
	}
	if b.Size != r.Size {
		return true
	}
	return modTimeDiffers(b.RemoteModTime, r.ModTime, precision)
}

func entriesLikelyEqual(l replica.Entry, r remote.Entry, precision time.Duration) bool {
	if l.IsDir || r.IsDir {
		return l.IsDir == r.IsDir
	}
	if l.IsSymlink != r.IsSymlink {
		return false
	}
	if l.Size != r.Size {
		return false
	}
	if precision >= fs.ModTimeNotSupported {
		return false
	}
	if r.ModTime.IsZero() || l.ModTime.IsZero() {
		return false
	}
	return !modTimeDiffers(l.ModTime, r.ModTime, precision)
}

func modTimeDiffers(a, b time.Time, precision time.Duration) bool {
	if a.IsZero() || b.IsZero() {
		return false
	}
	diff := a.Sub(b)
	if diff < 0 {
		diff = -diff
	}
	return diff > precision
}

func markAncestors(set map[string]bool, key string) {
	for {
		idx := strings.LastIndexByte(key, '/')
		if idx <= 0 {
			return
		}
		key = key[:idx]
		set[key] = true
	}
}

func pathDepth(relPath string) int {
	p := NormalizeRelPath(relPath)
	if p == "" {
		return 0
	}
	return strings.Count(p, "/") + 1
}

func actionPhase(a Action) int {
	switch a.Kind {
	case ActionConvergeBase:
		return 0
	case ActionCreateLocalPlaceholder, ActionUploadLocal:
		if a.IsDir {
			return 1
		}
		return 2
	case ActionMoveLocal, ActionMoveRemote:
		if a.IsDir {
			return 1
		}
		return 3
	case ActionUpdateLocalPlaceholder, ActionConflictPreserve:
		return 4
	case ActionDeleteLocal, ActionDeleteRemote:
		if !a.IsDir {
			return 5
		}
		return 6
	default:
		return 7
	}
}

func sortActions(actions []Action) {
	sort.Slice(actions, func(i, j int) bool {
		pi, pj := actionPhase(actions[i]), actionPhase(actions[j])
		if pi != pj {
			return pi < pj
		}
		// Group independent file actions by kind so batching and --transfers concurrency stay contiguous.
		if (pi == 2 || pi == 3 || pi == 5) && actions[i].Kind != actions[j].Kind {
			return actions[i].Kind < actions[j].Kind
		}
		di, dj := pathDepth(actions[i].RelPath), pathDepth(actions[j].RelPath)
		if pi == 6 {
			// Delete directories bottom-up so children are removed before parent Rmdir.
			if di != dj {
				return di > dj
			}
		} else if di != dj {
			// Create/process top-down so parent directories exist before children.
			return di < dj
		}
		return actions[i].RelPath < actions[j].RelPath
	})
}
