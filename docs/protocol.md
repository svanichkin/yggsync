# How yggsync works

Protocol version 3.

## Items and versions

A collection is a set of items under one name on all the devices. Of each item
a device keeps a record:

| Field | |
| --- | --- |
| `key` | its name, up to 4096 bytes |
| `version` | for each writer, the number of its last change: `{"201:…/K3VQ7M2XNA": 1798197600000}` |
| `deleted` | it was deleted: the record stays as a mark |
| `size`, `meta` | bytes; the source's own words, up to 1024 bytes |
| `modified` | Unix milliseconds |
| `blocks` | the SHA-256 of each block, one after another, base64 |
| `private` | a hint, not signed: closed to the other users of its computer |
| `of` | of the answer to a conflict: the ids of the two contents it was made of, sorted |
| `seq` | where it is in this device's index |
| `by`, `signer`, `sig` | the address of the device that made it, its Ed25519 public key, the signature |

Blocks are 128 KiB, doubled until there are at most 2048 of them, up to 64 MiB
(so 128 GiB for an item).

The content's id is the SHA-256 of the size (8 bytes, big endian), the length
of meta (8 bytes), meta, and the blocks' hashes.

A version that has seen all another has, and more, is newer and replaces it.
Two that each have something the other lacks were changed apart:

- the same content: the versions are joined, nothing else;
- otherwise the item is settled, and the device that settles it adds a change
  of its own to the joined version: so one version never means two contents;
- of two devices that meet, the one with the lower address settles the item and
  the other takes the result, giving its own record a new `seq` to be read again.

An answer is in no conflict with either of its two contents, nor with another
answer to the same two: it wins over the first, and of two answers one stays.

A writer is a device with one index: `address/name`, the name made with the
index. A device that lost its index is another writer, so old data put back is
in conflict with its later changes, not on top of them. A name that ends in `?`
is of what a first scan found, of an unknown time: in a conflict a known change
wins over it.

A writer's number for a key is the clock's milliseconds, or one more than the
last where the clock is behind.

## Connection

TCP, port 7778, on the Yggdrasil address. Yggdrasil encrypts, and vouches for
the address. A connection from an address not added is closed with no answer.

A frame:

```
kind    1 byte    0: JSON-RPC 2.0; 1: bytes asked for
length  4 bytes   big endian, at most 8 MiB, of kind 1 at most 1 MiB
data
```

A frame of kind 1 is the request's number (8 bytes, big endian) and the bytes.
Frames of other kinds are passed over. Both sides ask and answer over the one
connection.

| Method | Parameters | Result |
| --- | --- | --- |
| `hello` | `proto`, `collections`, `key` (it signs with) | the same of the other |
| `index` | `collection`, `epoch`, `after` | a page: `epoch`, `last`, `more`, `records` with a `seq` over `after`, `keys`; with the last page `seen` |
| `get` | `collection`, `key`, `id`, `from`, `size` (at most 256 KiB) | bytes |
| `seen` | `collection`, `seen`, `keys` | none (a notification) |
| `changed` | `collection` | none (a notification) |
| `pull` | | `true`, when the one asked has taken all it lacked |

Errors: 1 failed, 2 the content is gone (changed since: the index will tell), 3
another protocol, 4 too many requests.

## An exchange

Each side pulls from the other:

1. `hello`.
2. For each collection both share, `index` from where it stopped the last time.
   The place is a number in the peer's index of that epoch; an index lost or
   damaged begins a new epoch, and is read from its start.
3. For each record news here, the blocks that are not here already: not in the
   item as it is, nor in the download cut before. Each is checked.
4. The item is looked at once more, and replaced if it has not changed.
5. When all was taken, the place is kept, and a statement signed and sent.

After it, `changed` tells of news and the other pulls again.

## Statements

`{collection, device, at, has, entry, hash, signer, sig, without, more}`: when the device last
took all another had, by its clock; how much of each device's index it has (an
epoch and a number, by address); and the last entry of its journal.

Having taken all of a peer's index, a device has also what the peer said to
have of the others'. Every device passes on the latest statement of each. One
may forget its records up to the lowest number the statements of all the
devices give for its index.

`without` has the keys the device does not keep (a rule, a name its system does
not allow), `more` that the list is cut at 64 KiB.

A device that learns from the others that its index is an old one, from a
backup, begins a new epoch and is a new writer.

## Signatures

Ed25519. Strings go with their length before them (4 bytes), numbers are 8
bytes, all big endian.

- A change: `yggsync change 1\n`, by, collection, key, the number of the
  version's writers (4 bytes), each writer (sorted) and number, the content's
  id or `deleted`, modified, and the two ids of `of` if set.
- A statement: `yggsync seen 2\n`, device, collection, at, the number of
  devices, each address (sorted), epoch and number, entry, hash, the number of
  keys in `without`, each key, and `more` if set.

A key belongs to an address when the address is made of it, as Yggdrasil makes
it; or when it came in `hello` from that address; or, with less certainty, in
`keys` from another device.

## Files

In `Config.Dir`, readable by the user alone:

| | |
| --- | --- |
| `device.json` | the address, the key made here (a secret), the devices, the keys learned |
| `index/` | a file for each collection: lines of JSON, only added to, now and then written anew |
| `journal.jsonl` | the history: `{"event": …, "sig": …}`; an event has the SHA-256 of the one before |
| `base/` | contents to merge from, only with a merge function |
| `kv/` | keys told of that a store could not show yet, and whether as deleted |
| `lock` | held while the node is open |
| `tmp/` | downloads not finished, dropped after 7 days |
