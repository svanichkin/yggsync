# yggsync

A Go library that keeps data the same on several devices, each of which may be
offline at any time and change anything meanwhile. No server, no main device:
any two that meet over [Yggdrasil](https://yggdrasil-network.github.io/) bring
each other up to date, with what they took from others too.

It is the base alone. What is synced, you say: files, tokens, settings, cards,
rows of a database. A Syncthing of your own, or the sync inside your app, is
built on top.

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
- **No dependencies** but Go's standard library, no cgo. It builds for macOS,
  Linux, Windows, iOS, Android and Plan 9.

The API is young (v0) and may change.

## Install

```sh
go get github.com/svanichkin/yggsync
```

Go 1.27 or later.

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

| | |
| --- | --- |
| `Add`, `Remove`, `Devices` | the other devices, by Yggdrasil address; remembered |
| `Share` | a collection and how its conflicts are settled |
| `Scan`, `Changed` | look for changes here: in all of it, or in the items a watcher named |
| `Sync` | one exchange, both ways, with every device in reach; the others must `Serve` |
| `Serve` | keep in touch until the context ends |
| `Items` | what a collection holds |
| `History` | the journal: what changed, when, by whom, through whom |
| `Status` | when each device was last up to date, the one longest away first |
| `Verify` | check every item, signature and the journal |
| `Trim` | forget old history all devices have (`Serve` does it) |

**History.** `for e, err := range n.History()`: `e.What` is `EventChanged`
(here), `EventTaken` (from another device) or `EventSettled` (a conflict,
settled here); `e.At` is when, `e.Peer` whom it came through; `e.Change` has
the collection, the key, the device that made it (`By`) and whether it was a
deletion.

**Status.** `Last` is when the device was last up to date, by its own clock;
`Behind`, that it lacks something that is here.

**Errors.** `ErrNoYggdrasil` from `Open`: no `Network` given and no Yggdrasil
on the computer. `ErrDamaged` from `Verify`: an item's bytes are not those that
were signed.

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

Two things to mind:

- `List` must fail when it cannot tell what is there (the disk is not
  mounted). An item not listed is an item deleted, on every device.
- Keys come from other devices. A source of files must refuse (`ErrRefused`)
  one that leads out of its folder: `..`, an absolute path, a symbolic link.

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
| Bytes spoiled on the way or by a disk | hashes do not match: not put; `Verify` finds them on this device |
| A device alters another's change as it passes it on | the signature does not match |
| An entry of the journal changed, taken out of the middle or moved | the chain breaks; `History` and `Verify` tell |
| The end of the journal cut off, or all of it written anew | the other devices remember where it was and what it said (once they were met) |

And what it does not:

- **A device of yours that turned bad** can change and delete anything, as you
  can on it. Remove it.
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

## License

Copyright (c) 2026 s.vanichkin

yggsync is dual-licensed:

- **AGPL-3.0-only** ([LICENSE](LICENSE)): free to use, change and distribute.
  If you distribute a program with yggsync in it, or let people use a changed
  yggsync over a network, you must offer them the source of the whole program
  under the AGPL.
- **Commercial licence** ([COMMERCIAL.md](COMMERCIAL.md)) for closed-source
  products: s.vanichkin@me.com.
