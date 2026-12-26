# yggsync

A Go library that keeps data the same on several devices, each of which may be
offline at any time and change anything meanwhile. No server, no main device:
any two that meet over [Yggdrasil](https://yggdrasil-network.github.io/) bring
each other up to date, with what they took from others too.

What is synced, you say. Ready for use are a folder, an app's own store of keys
and values, and texts edited together; anything else is a small interface away.

- **Any data.** The library sees items: a key, bytes, a version. Where they
  are kept is behind a small interface, `Source`.
- **Offline first.** Changes made apart are found by versions, not by clocks,
  and settled as you choose: merged by your function, both kept, or the later
  one.
- **Little goes over.** Only the changed blocks of an item; a transfer cut
  goes on where it was.
- **A signed history.** Every change is signed by the device that made it and
  kept in a journal whose entries are chained. History, and the marks of what
  was deleted, are kept for the device longest away.
- **Your Yggdrasil node, or the computer's.** Give it the node inside your app,
  or give nothing and it uses the Yggdrasil installed on the system.
- **Few dependencies.** The core, `kv` and `text` need Go's standard library
  alone; `folder` adds `golang.org/x/sys` and `golang.org/x/text`. No cgo. It
  builds for macOS, Linux, Windows, iOS, Android and Plan 9; so far it is
  tested on macOS.

The API is young (v0) and may change.

## Install

```sh
go get github.com/svanichkin/yggsync
```

Go 1.27 or later.

## Ready stores

| Package | Keeps the same |
| --- | --- |
| `folder` | a folder: files, folders, their attributes |
| `folder/watch` | the same, seeing changes at once (a module of its own, with fsnotify) |
| `kv` | the keys and values of a store your app has: a table, the keychain, a file |
| `text` | plain texts that several people edit at once |

**A folder**

```go
f, err := folder.Share(n, "docs", "/Users/me/Documents", folder.Options{})
go f.Watch(ctx) // looks through it each minute; watch.Folder(ctx, f) sees at once
```

What is replaced or deleted is kept for 30 days (`Old`, `Restore`). While its
disk is not connected the folder is waited for, and nothing is deleted. Texts
changed in different lines are merged. Symbolic links are not synced. What only
its owner may read (mode 0600, a folder's 0700) is closed on the other devices
too; opened on one, it stays closed on the others. A folder is for one program
at a time (`ErrInUse`); that is not seen between two computers that share a
network disk, so sync such a folder from one of them.

**Keys and values**

```go
s, err := kv.Share(n, "settings", store, kv.Options{}) // store: Get, Set, Delete, Keys
store.Set("theme", dark)
s.Changed("theme")
```

The package keeps no values of its own. Values are up to 1 MiB each and come one by one:
what must change together is to be one value. A store that is empty when it is
shared, and was not before, is taken for lost and filled from the others. If it
had something before and cannot list its keys now (it is locked, or away),
`kv.Share` returns the error and shares nothing: call it again later. The same
holds for a store that was away (`yggsync.ErrAway`) while shared: when it is
back, call `There` before writing to it. If only your own code saw it away, call
`s.Away()` first. Tell
`Deleted` of every key you delete: a store whose keys were all told of so is
empty, not lost. An error from `s.Close` may mean that some of them could not be looked
at yet; the next `kv.Share` does it.

**Rows here, files there.** Devices may keep one collection in different ways:
a folder on one, a database on another. `kv.Form` turns a row into the file and
back:

```go
kv.Options{Form: &kv.Form{
	Name:   func(id string) string { return id + ".md" },
	Key:    func(name string) string { id, _ := strings.CutSuffix(name, ".md"); return id },
	Encode: rowToFile,
	Decode: fileToRow,
}}
```

There and back must give the same bytes. A value that does not is not synced
until it is mended, and is told to `OnError` (`kv.ErrForm`); the rest goes on.

**Texts**

```go
notes, err := text.Share(n, "notes", store, text.Options{OnNews: func(name string) { … }})
d, err := notes.Open("shopping")
d.Edit(0, 0, "milk\n")        // typed here
for _, e := range d.Take() { … } // typed elsewhere
```

There are no conflicts: edits made apart come together. If `Close` of the texts
fails, call it again: it is nil when everything is on the disk.

**Conflicts** in `folder` and `kv`. The later version takes the place at once;
`Options.Conflict` says what becomes of the earlier one:

| | |
| --- | --- |
| `Newest` (default) | a folder keeps it among the old versions; in `kv` it is gone |
| `KeepBoth` | it is put beside, with the date in its name |
| `Ask` | it waits on every device until one of them answers: `Conflicts`, `Resolve` |

Copies of one second get a number: `(conflict … 2)`. When some conflicts cannot
be read, `Conflicts` of `kv` gives the others together with the error.

`Resolver` is a function of yours that answers instead of the user.

`Resolve` gives `yggsync.ErrChanged` if what is in place is not what it was when
`Conflicts` was called: call `Conflicts` again.

## Use

```go
n, err := yggsync.Open(yggsync.Config{
	Dir:      "/path/to/its/own/folder",
	OnChange: func(collection, key string) { /* an item came */ },
	OnError:  func(collection, key string, err error) { log.Println(collection, key, err) },
})
defer n.Close()

// The same name on every device; source is yours (below).
err = n.Share("notes", source, yggsync.Options{})

fmt.Println(n.Address())       // what the other devices Add
err = n.Add("201:62db:…")      // another device; it must Add this one too

err = n.Scan(ctx, "notes")     // look for what was changed here
err = n.Sync(ctx)              // once, with all that can be reached now
err = n.Serve(ctx)             // or for good: answers, redials, tells of changes
```

`OnChange` and `OnError` may ask the node anything. Call `Close`, `Unshare`,
`Pull` and `Sync` from them in a goroutine only: those wait for them to return.
`Close` may be called more than once: each call waits for the same end and gives
the same error.
`Dir` must be neither inside a shared folder nor around one
(`folder.ErrOverlap`): the device's key is in it.

| | |
| --- | --- |
| `Add`, `Remove`, `Devices` | the other devices, by Yggdrasil address; remembered |
| `SetDevices` | the whole list at once; needed after `device.json` was lost, before old history is trimmed again |
| `Share` | a collection and how its conflicts are settled |
| `Unshare` | end the sharing for now: the source is not used any more, the history waits for the other devices |
| `Forget` | give up a collection for good, after `Unshare`; for a folder, `folder.Forget` |
| `Scan`, `Changed` | look for changes here: in all of it, or in the items a watcher named |
| `Flush` | put what is known of a collection on the disk |
| `Settled`, `Answered` | for a package that answers conflicts: wait until one is settled; tell that an item is the answer to it |
| `Sync` | one exchange, both ways, with every device in reach; the others must `Serve` |
| `Serve` | keep in touch until the context ends |
| `Items` | what a collection holds |
| `History` | the journal: what changed, when, by whom, through whom |
| `Status` | when each device was last up to date, the one longest away first |
| `Verify` | check every item, signature and the journal |
| `Mend` | look for items damaged on the disk, and take them whole from another device |
| `Copies` | which devices are known to have an item |
| `Waiting` | the source is not there now (its disk is not connected) |
| `Trim` | forget old history all devices have (`Serve` does it) |

**History.** `for e, err := range n.History()`: `e.What` is `EventChanged`
(here), `EventTaken` (from another device) or `EventSettled` (a conflict,
settled here); `e.At` is when, `e.Peer` whom it came through; `e.Change` has
the collection, the key, the device that made it (`By`) and whether it was a
deletion.

**Status.** `Last` is when the device was last up to date, by its own clock;
`Behind`, that it lacks something that is here.

**Errors.** `ErrNoYggdrasil` from `Open`: no `Network` given and no Yggdrasil
on the computer. `ErrKeyLost` from `Open`: the folder has a device's history and
not its key. Put `device.json` back, or open a new folder as another device.
`ErrDamaged` from `Verify`: an item's bytes are not those that
were signed. `ErrInUse`: the program runs twice. `ErrLoop`: an item is changed
back and forth by itself, by a source or another program; its change waits,
longer each time, and a new one made here goes at once. `ErrClosed`: the node
was closed. `folder.ErrClosed`: the folder was; nothing in it is changed after
its `Close`. `kv.ErrClosed`: the store was; yours is not used after its `Close`.
`ErrNoLock`, told to `OnError`: there are no locks here, so a second start is not
stopped.

**Connections of your own.** `Connect` runs the exchange over any connection
whose other end you have made sure of; `Session` has `Run`, `Pull`, `Sync` and
`Close`. `AddressOf` gives the address of a node's key.

Every device is to be told of all the others: history is kept for those it
knows.

### Yggdrasil

With `Config.Network` nil, the Yggdrasil running on the computer is used: the
library finds its address, listens on it and dials from it alone, so that with
Yggdrasil stopped nothing leaves in the clear.

An app with a node inside gives it. The library starts no node and changes
nothing in yours. [`*ygg.Node`](https://github.com/svanichkin/ygg) fits as it
is; so does anything with these two methods:

```go
type Network interface {
	ListenTCP(port int) (net.Listener, error)
	DialTCP(address string, port int) (net.Conn, error)
}
```

```go
node, err := ygg.New("node.json")
n, err := yggsync.Open(yggsync.Config{
	Dir:     dir,
	Network: node,
	Key:     ed25519.PrivateKey(node.Config.PrivateKey), // signs the history; for good
})
```

It must be Yggdrasil, or as good: the library adds no encryption, and takes
the address a connection comes from for proof of who it is. It uses TCP port
7778 (`Config.Port`).

### A source

```go
type Source interface {
	List(ctx context.Context) ([]Item, error)
	Stat(key string) (Item, error)
	Open(key string) (Content, error)
	Put(it Item, content io.Reader, old string) (Item, error)
	Remove(key, old string) error
}
```

An `Item` has a `Stamp`: any string that is another one whenever the item may
have changed (for a file: its time, size and inode). `Put` and `Remove` are
given the stamp the library knew, and answer `ErrChanged` when the item is
another by now, so that a change made at that very moment is not lost.

Where times go by steps (4 ms on Linux, about 16 on Windows), an item changed
twice within one has the same stamp both times. End the stamp of an item changed
just now with `yggsync.Unsettled`: it is read again at each look, until you give
the stamp without it.

Two things to mind:

- `List` must fail when it cannot tell what is there (the disk is not
  mounted). An item not listed is an item deleted, on every device.
- Keys come from other devices. A source of files must refuse (`ErrRefused`)
  one that leads out of its folder: `..`, an absolute path, a symbolic link.

`sourcetest.Run` checks a source of yours. A source may also be a `Flusher`
(waits for the disk once for many items), a `Stager` (puts large items
together in place) or a `Chooser` (says by size what it cannot take, before it
is fetched), and may answer `ErrAway` and `ErrIgnored`. `List` may answer
`ErrLost`: what was there is lost, not deleted, and comes back from the others.

A small source in memory is in [`yggtest/ygg_test.go`](yggtest/ygg_test.go).

### Conflicts

An item changed on two devices apart:

| `Options` | |
| --- | --- |
| `Conflict: KeepBoth` (default) | the later change stays, the other is put beside it: `name.conflict-20261225-142000-1a2b3c4d.txt` |
| `Conflict: Newest` | the later change stays alone. For tokens and settings |
| `Merge: func(key, base, earlier, later)` | your function makes one of the two; `base` is the last content both came from |

Changed on one and deleted on another: the change stays. Changed the same way
on both: no conflict.

"Later" goes by the devices' clocks, and by them only here: what has seen what
is told by versions.

## History, and how long it is kept

An entry stays `Config.Keep` (30 days) **and** until every device has what it
tells of. After each exchange a device signs a statement: when it was, and how
much it has of each device's changes. The statements go from device to device,
so all know who is furthest behind, even those that never meet it. Without
this a device long away would bring back what was deleted.

A device lost for good holds the history until it is taken out with `Remove`,
on every device.

## What it protects from

| | |
| --- | --- |
| A stranger connects | not one of the devices (`Add`): reset at once, before a byte is read, with nothing said, kept or started for it |
| Strangers connect in their thousands | the same for each; out of files, `Serve` waits and goes on |
| One of your devices floods the others | at most 16 MiB of requests, 1024 requests and 8 connections of one device at once; past that it is refused or cut off |
| One of your devices sends what no device could make | the record is passed over and told to `OnError`; the rest goes on |
| Bytes spoiled on the way or by a disk | hashes do not match: not put; `Verify` finds them on this device |
| A device alters another's change as it passes it on | the signature does not match |
| An entry of the journal changed, taken out of the middle or moved | the chain breaks; `History` and `Verify` tell |
| The end of the journal cut off, or all of it written anew | the other devices remember where it was and what it said (once they were met) |

And what it does not:

- **A device of yours that turned bad** can change and delete anything, as you
  can on it. Remove it.
- **Your devices from each other.** Each device you `Add` can get every
  collection the node shares: names keep nothing from it. For groups that are
  not to see each other's data, open a node for each, with its own `Dir` and
  `Port`.
- **A connection of your own.** With `Connect` it is the app that makes sure who
  is on the other side, and that nobody reads on the way. The library checks
  neither.
- **A flood that fills the line**, or the Yggdrasil node itself. By the time
  the library sees a stranger, the node has taken its connection. To stop it
  sooner, close TCP port 7778 to other addresses in the firewall.
- **The key.** By default a device signs with a key made at its first opening,
  and the others learn it when they meet. Of a device not met yet, or its
  former key, they have another device's word; the history marks such entries
  `Told`. Give the Yggdrasil node's own key as `Config.Key` and there is
  nothing to believe: the address is made of it.
- **The start of the journal.** Old entries are dropped by design, so one cut
  from its start does not show.
- **Data at rest.** The library encrypts no files, neither its own nor yours.

Each device's journal tells what happened there. Of five changes made offline
the others get, and note, the last.

## How it works

The protocol and the files are in [docs/protocol.md](docs/protocol.md).

## Tests

```sh
bash scripts/check.sh
```

Besides the unit tests, a simulation: 3 or 4 devices with wrong clocks change,
delete, meet in any order, lose the connection halfway, restart and lose their
index; in each of 450 runs all must end up the same. The module
[`yggtest`](yggtest) tries the library over real Yggdrasil nodes;
`YGGSYNC_SYSTEM=1 go test ./...` there adds the Yggdrasil installed on the
computer.

[`cases`](cases) goes through the cases of use one by one, over folders,
databases and one with the other: lost connections, lost and restored data,
renames, conflicts, a journal tampered with.

## License

Copyright (c) 2026 s.vanichkin

yggsync is dual-licensed:

- **AGPL-3.0-only** ([LICENSE](LICENSE)): free to use, change and distribute.
  If you distribute a program with yggsync in it, or let people use a changed
  yggsync over a network, you must offer them the source of the whole program
  under the AGPL.
- **Commercial licence** ([COMMERCIAL.md](COMMERCIAL.md)) for closed-source
  products: s.vanichkin@me.com.
