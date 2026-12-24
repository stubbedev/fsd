# fsd

File system delta: a low overhead file watching library for Go.

`fsd` turns native operating system change notifications into a filtered stream of
create, modify and delete events, and on request renames, attribute changes,
opens and closes. It is meant to be imported by other Go programs
and has no dependencies beyond `golang.org/x/sys`. It never needs cgo.

## Backends

| OS | Mechanism |
| --- | --- |
| Linux | inotify, one non-recursive watch per directory |
| macOS | FSEvents |
| FreeBSD, OpenBSD, NetBSD, DragonFly BSD | kqueue `EVFILT_VNODE` watches |
| Windows | `ReadDirectoryChangesExW` with one handle per root, recursive only where a pattern needs it |
| Everything else | polling fallback |

The kernel notification backends use no polling, no per-event goroutines and no
shell processes. Buffers are reused between reads, event slices are reused
between batches, and the hot path from kernel event to `Event` channel performs
zero allocations.

## Usage

```go
package main

import (
	"fmt"
	"log"

	"github.com/stubbedev/fsd"
)

func main() {
	w, err := fsd.New(
		fsd.WithBaseDir("/srv/app"),
		fsd.WithPaths("src/**/*.{go,mod}", "config/**"),
		fsd.WithExclude("**/node_modules/**", "**/vendor/**"),
		fsd.WithKinds(fsd.Create, fsd.Modify, fsd.Delete),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer w.Close()

	for {
		select {
		case ev := <-w.Events():
			fmt.Printf("%s %s (dir=%v)\n", ev.Kind, ev.Path, ev.IsDir)
		case err := <-w.Errors():
			log.Printf("watch error: %v", err)
		}
	}
}
```

`Event.Path` is an absolute path in native OS form. `Event.Time` is UTC. A
rename is reported as a delete of the old path followed by a create of the new
path, unless the watcher asks for `MoveOut` and `MoveIn`. Directory events
carry `IsDir = true`, so a new subfolder anywhere under a watched tree arrives
as a `Create` event with `IsDir` set to true.

### Event kinds

`WithKinds` picks the kinds a watcher reports. Without it a watcher reports
`Create`, `Modify` and `Delete`, and the kernel is asked only for what those
need. Every other kind is asked of the kernel only when it is listed, and only
for the directories and files whose patterns need it.

| Kind | `String()` | Reported when |
| --- | --- | --- |
| `Create` | `create` | a path appears; also a path renamed into place, unless `MoveIn` is wanted |
| `Modify` | `modify` | a file's contents are written |
| `Delete` | `delete` | a path disappears; also a path renamed away, unless `MoveOut` is wanted |
| `MoveIn` | `move-in` | a path arrives by a rename, such as an atomic save renaming a finished temporary file over its target |
| `MoveOut` | `move-out` | a path is renamed away |
| `Attrib` | `attrib` | the metadata of a file or directory changes: permissions, owner, ACLs, extended attributes, timestamps set explicitly, a file's link count |
| `Open` | `open` | a file is opened |
| `CloseWrite` | `close-write` | a file opened for writing is closed |
| `CloseNoWrite` | `close-nowrite` | a file opened without write access is closed |

A watcher that asks for `MoveIn` gets it in place of `Create` for a path that
arrived by a rename, and one that asks for `MoveOut` gets it in place of
`Delete` for a path a rename took away; a watcher that asks for neither sees a
rename as `Delete` and `Create`, as before. A rename over an existing path is
a `MoveIn` of that path; Windows may report a `Delete` of the replaced file
first. The contents of a directory renamed into a watched tree are reported as
`Create`, the directory itself as `MoveIn`.

`Open`, `CloseWrite` and `CloseNoWrite` are reported for files, never for
directories; `Modify` neither. Where a backend cannot report a kind, `New`
fails with an error matching `fsd.ErrUnsupportedKind` that names the kind, the
backend and the operating system, rather than watching for events that never
come:

| Kind | Linux | macOS | FreeBSD, NetBSD | OpenBSD, DragonFly BSD | Windows | Polling |
| --- | --- | --- | --- | --- | --- | --- |
| `Create`, `Modify`, `Delete` | yes | yes | yes | yes | yes | yes |
| `MoveIn`, `MoveOut` | `IN_MOVED_TO`, `IN_MOVED_FROM` | `ItemRenamed` | no | no | `FILE_ACTION_RENAMED_NEW_NAME`, `_OLD_NAME` | no |
| `Attrib` | `IN_ATTRIB` | `ItemInodeMetaMod`, `ItemChangeOwner`, `ItemXattrMod`, `ItemFinderInfoMod` | `NOTE_ATTRIB`, `NOTE_LINK` | `NOTE_ATTRIB`, `NOTE_LINK` | `FILE_NOTIFY_CHANGE_ATTRIBUTES`, `FILE_NOTIFY_CHANGE_SECURITY` | mode, owner, link count, change time |
| `Open` | `IN_OPEN` | no | `NOTE_OPEN` | no | no | no |
| `CloseWrite` | `IN_CLOSE_WRITE` | no | `NOTE_CLOSE_WRITE` | no | no | no |
| `CloseNoWrite` | `IN_CLOSE_NOWRITE` | no | `NOTE_CLOSE` | no | no | no |

kqueue learns of a new or vanished entry by listing its directory again, and
the polling backend by scanning, so neither can tell a rename from a create or
a delete. On macOS a path FSEvents flags as renamed is `MoveIn` when it exists
and was not also flagged as created, and `MoveOut` when it is gone and was not
also flagged as removed; otherwise `Create` or `Delete`. Windows reports a file
moved in from outside the watched directory as added, so it arrives as
`Create`. FSEvents, Windows and the polling backend have no way to see a file
being opened. NetBSD reports opens and closes from NetBSD 10 on.

### Dynamic watches

```go
w, _ := fsd.New(fsd.WithBaseDir(root), fsd.WithExclude("**/.git/**"))
defer w.Close()

_ = w.Add("assets/**/*.{png,svg}")
_ = w.Remove("assets/**/*.{png,svg}")
```

`Add` and `Remove` accept the same patterns as `WithPaths`. Adding a pattern
that is already watched is a no-op. When `Add` returns an error, none of its new
patterns is watched. Passing many patterns to one call is cheaper than one call
for each. Calling either after `Close` returns an
error matching `fsd.ErrClosed`.

### Flushing

```go
err := w.Flush(func(ev fsd.Event) { handle(ev) })
```

`Flush` collects every change the OS has recorded so far and hands each
pending event to the callback, in order, before it returns; debounced events
are handed over without waiting for the quiet period. A program that must
know the state of the disk at a point in time calls `Flush` instead of
waiting for events to arrive. An overflow it causes is already on `Errors()`
when it returns. The callback must not call `Flush`.

On Linux, the BSDs, Windows and the polling backend the hand-over is exact:
every change made before the call is included. On macOS `Flush` asks the
FSEvents daemon for what it has seen, which can lag the kernel by a few
milliseconds.

A program that only needs the disk state at the moments it asks, such as a
language server checking for edits before it answers a request, creates its
watcher with `WithFlushOnly()`. No goroutine then reads the OS while it is
idle: the kernel queues changes and `Flush` reads them, so a busy directory
costs the process nothing until it calls `Flush`. A kernel queue that fills up
in the meantime is reported as `ErrOverflow`. macOS has no kernel queue to
read from, so there FSEvents still delivers into the watcher's buffer.

### Errors

Draining `Errors()` is optional. Errors never hold up event delivery: when the
error channel is full, further errors are counted instead of queued, and once
there is room again a `*fsd.DroppedErrorsError` reports how many were lost.

The watcher never waits for its consumer. Up to `WithBuffer(n)` events are
queued for a consumer that is busy; past that, events are dropped and
`fsd.ErrOverflow` is reported once, exactly like a kernel queue overflow. A
consumer that sees it should rescan what it watches. `Add`, `Remove` and
`Close` never block on undelivered events, so they are safe to call from the
goroutine that reads `Events()`.

### Options

| Option | Effect |
| --- | --- |
| `WithBaseDir(dir)` | Directory relative patterns resolve against; defaults to the working directory at `New` |
| `WithPaths(patterns...)` | Watch patterns or literal paths |
| `WithInclude(patterns...)` | Keep only events matching at least one pattern |
| `WithExclude(patterns...)` | Drop events matching any pattern |
| `WithKinds(kinds...)` | Report only the listed event kinds (default `Create`, `Modify`, `Delete`); see [Event kinds](#event-kinds) |
| `WithFilter(fn)` | Custom predicate applied after pattern and kind filters |
| `WithDebounce(d)` | Hold an event back until its kind and path have been quiet for `d`, and deliver only the last one |
| `WithInitialEvents()` | Emit `Create` events for paths that already match when registered; a path created or removed during that scan is reported by its own events only |
| `WithBuffer(n)` | Events queued for a busy consumer before `ErrOverflow` (default 16384) |
| `WithFlushOnly()` | Read changes from the OS only inside `Flush`, and once after the scan of `WithInitialEvents()`; `Events()` stays empty |

## Patterns

Patterns use `/` as the separator on every platform, resolve relative to the
base directory unless absolute, and support:

- `*` any run of characters within one path segment
- `?` one character within a segment
- `[abc]`, `[a-z]`, `[!a-z]` character classes
- `**` zero or more path segments
- `{a,b}` brace alternatives
- `\` escapes a metacharacter

`fsd.Literal(path)` turns a path into a pattern that matches it exactly. On
Windows a `\` is a separator unless it precedes one of `[]{}`, so native paths
that contain those characters must go through `fsd.Literal`.

A literal directory path is watched recursively. A literal file path is watched
for changes, deletion and recreation. A literal path that does not exist yet is
watched for creation and, once it becomes a directory, for changes beneath it.

Patterns are compiled once and indexed by their root directory, so matching an
event costs one map lookup per directory level of its path, however many
patterns are registered. Matching uses a small NFA over path segments with no
per-event allocations. Adding a pattern under an already watched root only
walks the new pattern's directory. When a pattern has a static prefix such as
`src/**/*.go`, that prefix becomes the watch root, so unrelated directories are
never watched. Excluded subtrees whose pattern covers all descendants, such as
`**/node_modules/**`, are skipped by every directory walk, and on Linux and
the BSDs are never watched.

## Platform notes

- Linux: one inotify watch is kept per directory, read through the Go runtime
  poller. A directory asks the kernel for writes, attribute changes, opens or
  closes only when a pattern can match a file in it and that kind is wanted; a
  literal file path gets a watch on the file itself, so its neighbours' events
  never leave the kernel. New directories are watched as soon as they appear; directories
  moved in with existing contents produce create events for the contents.
  Queue overflow reports `fsd.ErrOverflow` and re-arms watches.
- macOS: one FSEvents stream covers every watch root, with no per-file
  descriptors. It restarts when roots are added or removed, so pass many
  patterns to one `Add` or `Remove` call. CoreServices is loaded with `dlopen` when the first watcher is
  created, without cgo. FSEvents can merge flags for one path, so an
  ambiguous change is resolved with one `lstat`. Symlinked roots such as
  `/var` are reported under the path that was watched. FSEvents can deliver
  changes made just before a root was added; for a few seconds after a root
  is added, one `lstat` drops a creation of a path born before the root and a
  modification or rename of a path last changed before it.
- BSD: kqueue requires an open descriptor per watched directory, and one per
  regular file a pattern asks `Modify`, `Attrib`, `Open`, `CloseWrite` or
  `CloseNoWrite` for. A directory a pattern matches without reaching below it
  is opened only when `Attrib` is wanted. Devices and FIFOs are never opened
  for watching, since opening one has effects of its own, so only regular files
  report those kinds.
  kqueue merges repeated notes on one file between two reads: a file opened
  twice before fsd reads the queue is reported as opened once. Directory changes are detected by comparing directory listings.
  Registrations are batched into one `kevent` call where the OS supports
  `EV_RECEIPT`.
- Windows: one `ReadDirectoryChangesExW` handle per watch root, recursive only
  when a pattern can match below the root's direct children. Nested roots
  share their topmost root's handle, because an open handle on a directory
  stops its ancestors from being renamed. Write notifications are only
  requested when `Modify` is wanted, attribute and security notifications only
  when `Attrib` is. Windows reports both as one "modified" action; when a
  watcher wants both, a change is `Attrib` if it moved the file's change time
  past its last-write time, and `Modify` otherwise. A write that extends a file
  before its timestamps are updated, soon after an attribute change, can
  therefore be reported as `Attrib`. Handles are all
  completed through a single I/O completion port. Each notification carries
  the file attributes, so `IsDir` needs no extra lookups. Windows may report an
  8.3 short name beneath a root; it is expanded, unless the entry that has it is
  already gone. Requires Windows 10
  1709 or later.
- The polling fallback scans once per second. It reports `Attrib` when a
  path's mode, owner or link count changes, or its change time moves while its
  size and modification time stay put; on Windows it compares file attributes
  other than the archive bit, which every write sets. Build with `-tags fsd_poll` to
  use it on any platform, for example on network filesystems where kernel
  notifications do not fire.
- When the directory a pattern is rooted at is deleted or moved away, a delete
  of that directory is reported even though the pattern itself only covers what
  is beneath it. A move away reports no deletes for the contents on Linux and
  macOS, just as for any other directory moved out of a tree. On Windows a
  move of the root itself goes unnoticed: the handle follows the directory, and
  its changes are still reported under the old path. Otherwise the nearest
  directory that still exists is watched until the root returns. What it holds
  by then is reported as created.
- On every platform, removing a watch pattern drops the kernel watches that no
  remaining pattern needs.
- Symbolic links to directories are not followed while walking a tree. A
  pattern whose directory is reached through a symlink, such as one under
  `/tmp` on macOS, or through a Windows 8.3 short name, gets a watch root of
  its own at that path. A directory watched under several paths reports each
  change under all of them.

## Development

```sh
just check
```

`just check` runs vet, golangci-lint, tests (for the native backend and the
polling backend) and a build check. The flake
provides the pinned Go toolchain and tools: `nix develop`, or `direnv allow`.
