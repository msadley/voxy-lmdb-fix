# voxy-lmdb-fix

A lightweight Fabric companion mod that fixes and optimizes the `LMDB` storage backend in Voxy `0.2.13-alpha` (`1.20.1`) without modifying Voxy's jar.

## What It Fixes
- **Windows directory open bug:** Removes `MDB_NOSUBDIR` so LMDB opens the directory created by Voxy's `ConfigBuildCtx.ensurePathExists()` (`data.mdb` + `lock.mdb`).
- **Async durability & thread safety:** Opens with `MDB_NOSYNC | MDB_NOMETASYNC | MDB_NOTLS` and `MDB_CREATE | MDB_INTEGERKEY` using native-endian keys via `MemoryUtil`.
- **Deadlock-free auto-grow:** Uses `ReentrantReadWriteLock` + `writeMutex`, aborts before resizing on `MDB_MAP_FULL`, never calls `mdb_txn_abort` after `mdb_txn_commit`, and grows 64 MB → +64 MB / +128 MB.
- **Safe reopen:** Sizes `initialMapSize` from existing `data.mdb` length + headroom so growing DBs never shrink on reopen.
- **Missing methods & guards:** Implements `iteratePositions(int level, LongConsumer)`, handles `MDB_NOTFOUND` cleanly in `deleteSectionData`, preserves caller `ByteBuffer` positions in `putIdMapping`, and guards against double-close.

## Build & Test
```powershell
.\build.ps1 -RunTest
```
Output jar: `build\libs\voxy-lmdb-fix-1.0.0.jar`.
