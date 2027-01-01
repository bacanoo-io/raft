# Tests with the released library

These tests put servers with this library and servers with the last released library of Norca
into one cluster. They replace the servers one after the other, in both directions. So a
cluster can change to this library, and back, while it runs.

## Which library is the other one

`raft-previous-version` is a Git submodule of this same repository at the tag of the last
release, now `v1.8.0-norca.3`. After a release, set it to the new tag:

```
git submodule update --init raft-compat/raft-previous-version
git -C raft-compat/raft-previous-version fetch --tags
git -C raft-compat/raft-previous-version checkout <tag>
git add raft-compat/raft-previous-version
```

If your clone is older than this submodule, run `git submodule sync` once before that.

It is not the library of HashiCorp. This library writes the time of an entry in the format of
`go-msgpack` v1.1.5, because the clusters of Norca have such entries. The library of HashiCorp
writes another format, and the two cannot read the entries of each other. So no cluster can have
both, and a test of both says nothing.

## How to run them

```
cd raft-compat
go test ./...
```

The tests run without `-race`. The released library runs in the same program, and nobody can
change it any more. A data race in it is not an error of this library. The tests of this library
itself run with `-race`.

No test needs a fast computer. An election takes at least half a second, and a limit of one
minute only ends a test that hangs.
