package com.msadley.voxylmdbfix;

import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import me.cortex.voxy.common.config.storage.StorageBackend;
import me.cortex.voxy.common.util.MemoryBuffer;
import me.cortex.voxy.common.util.UnsafeUtil;
import org.lwjgl.PointerBuffer;
import org.lwjgl.system.MemoryStack;
import org.lwjgl.system.MemoryUtil;
import org.lwjgl.util.lmdb.LMDB;
import org.lwjgl.util.lmdb.MDBEnvInfo;
import org.lwjgl.util.lmdb.MDBVal;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.LongConsumer;

public class FixedLMDBStorageBackend extends StorageBackend {
    private static final Logger LOGGER = LoggerFactory.getLogger("voxy-lmdb-fix");

    private static final long INITIAL_MAP_SIZE = 64L * 1024L * 1024L;
    private static final long GROW_STEP_SMALL = 64L * 1024L * 1024L;
    private static final long GROW_STEP_LARGE = 128L * 1024L * 1024L;
    private static final long LARGE_MAP_THRESHOLD = 256L * 1024L * 1024L;
    private static final long REOPEN_HEADROOM = 16L * 1024L * 1024L;
    private static final int MAX_WRITE_ATTEMPTS = 32;

    // Coalesced write-batching thresholds
    private static final int BATCH_MAX_ENTRIES = 128;
    private static final long BATCH_MAX_BYTES = 4L * 1024L * 1024L;
    private static final long BATCH_FLUSH_INTERVAL_MS = 50L;
    private static final byte[] DELETE_TOMBSTONE = new byte[0];

    // Directory mode (no MDB_NOSUBDIR): path holds data.mdb + lock.mdb
    private static final int OPEN_FLAGS = LMDB.MDB_NOSYNC | LMDB.MDB_NOMETASYNC | LMDB.MDB_NOTLS;
    // Native-endian unsigned integer keys (8-byte section positions, 4-byte ID mappings)
    private static final int DBI_FLAGS = LMDB.MDB_CREATE | LMDB.MDB_INTEGERKEY;

    // Strict lock order: writeMutex -> rwLock -> pendingLock
    private final Object writeMutex = new Object();
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
    private final Object pendingLock = new Object();
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private Long2ObjectOpenHashMap<byte[]> pending = new Long2ObjectOpenHashMap<>();
    private long pendingBytes = 0L;
    private volatile Long2ObjectOpenHashMap<byte[]> flushingSnapshot = null;

    private final long env;
    private final int sectionDbi;
    private final int idMappingDbi;
    private volatile long currentMapSize;
    private final ScheduledExecutorService flusher;

    public FixedLMDBStorageBackend(String dirPath) {
        File dir = new File(dirPath);
        if (!dir.exists() && !dir.mkdirs()) {
            throw new IllegalStateException("[voxy-lmdb-fix] Failed to create LMDB directory: " + dirPath);
        }
        if (!dir.isDirectory()) {
            throw new IllegalStateException("[voxy-lmdb-fix] LMDB path is not a directory: " + dirPath);
        }

        long initialMapSize = computeInitialMapSize(dir);
        long createdEnv = 0L;
        ScheduledExecutorService createdFlusher = null;
        boolean success = false;
        try {
            try (MemoryStack stack = MemoryStack.stackPush()) {
                PointerBuffer envPtr = stack.mallocPointer(1);
                checkError(LMDB.mdb_env_create(envPtr), "mdb_env_create");
                createdEnv = envPtr.get(0);

                checkError(LMDB.mdb_env_set_maxdbs(createdEnv, 4), "mdb_env_set_maxdbs");
                checkError(LMDB.mdb_env_set_maxreaders(createdEnv, 256), "mdb_env_set_maxreaders");
                checkError(LMDB.mdb_env_set_mapsize(createdEnv, initialMapSize), "mdb_env_set_mapsize");
                checkError(LMDB.mdb_env_open(createdEnv, dir.getAbsolutePath(), OPEN_FLAGS, 0664), "mdb_env_open");

                MDBEnvInfo info = MDBEnvInfo.calloc(stack);
                checkError(LMDB.mdb_env_info(createdEnv, info), "mdb_env_info");
                this.currentMapSize = Math.max(initialMapSize, info.me_mapsize());
            }

            this.env = createdEnv;
            int[] dbis = openDatabases(this.env);
            this.sectionDbi = dbis[0];
            this.idMappingDbi = dbis[1];

            createdFlusher = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "voxy-lmdb-flusher");
                t.setDaemon(true);
                return t;
            });
            createdFlusher.scheduleWithFixedDelay(
                    this::flushPendingSafely,
                    BATCH_FLUSH_INTERVAL_MS,
                    BATCH_FLUSH_INTERVAL_MS,
                    TimeUnit.MILLISECONDS
            );
            this.flusher = createdFlusher;
            success = true;

            LOGGER.info(
                    "[voxy-lmdb-fix] Opened LMDB storage at {} (mapSize={} MB, flags=NOSYNC|NOMETASYNC|NOTLS, batch={}/{}MB/{}ms)",
                    dir.getAbsolutePath(),
                    this.currentMapSize / (1024L * 1024L),
                    BATCH_MAX_ENTRIES,
                    BATCH_MAX_BYTES / (1024L * 1024L),
                    BATCH_FLUSH_INTERVAL_MS
            );
        } finally {
            if (!success) {
                if (createdFlusher != null) {
                    createdFlusher.shutdownNow();
                }
                if (createdEnv != 0L) {
                    LMDB.mdb_env_close(createdEnv);
                }
            }
        }
    }

    private static long computeInitialMapSize(File dir) {
        File dataFile = new File(dir, "data.mdb");
        if (dataFile.isFile() && dataFile.length() > 0L) {
            long needed = dataFile.length() + REOPEN_HEADROOM;
            long aligned = alignUp(needed, GROW_STEP_SMALL);
            return Math.max(INITIAL_MAP_SIZE, aligned);
        }
        return INITIAL_MAP_SIZE;
    }

    private static long alignUp(long value, long alignment) {
        long remainder = value % alignment;
        return remainder == 0L ? value : value + (alignment - remainder);
    }

    private static int[] openDatabases(long env) {
        try (MemoryStack stack = MemoryStack.stackPush()) {
            PointerBuffer txnPtr = stack.mallocPointer(1);
            checkError(LMDB.mdb_txn_begin(env, 0L, 0, txnPtr), "mdb_txn_begin (openDatabases)");
            long txn = txnPtr.get(0);
            boolean commitCalled = false;
            try {
                var dbiBuf = stack.mallocInt(1);
                checkError(LMDB.mdb_dbi_open(txn, "world_sections", DBI_FLAGS, dbiBuf), "mdb_dbi_open(world_sections)");
                int secDbi = dbiBuf.get(0);
                checkError(LMDB.mdb_dbi_open(txn, "id_mapping", DBI_FLAGS, dbiBuf), "mdb_dbi_open(id_mapping)");
                int idDbi = dbiBuf.get(0);

                commitCalled = true;
                checkError(LMDB.mdb_txn_commit(txn), "mdb_txn_commit (openDatabases)");
                return new int[]{secDbi, idDbi};
            } finally {
                if (!commitCalled) {
                    LMDB.mdb_txn_abort(txn);
                }
            }
        }
    }

    private void flushPendingSafely() {
        try {
            drainPendingBatch();
        } catch (Throwable t) {
            LOGGER.error("[voxy-lmdb-fix] Periodic batch flush failed", t);
        }
    }

    private void drainPendingBatch() {
        synchronized (this.writeMutex) {
            drainPendingBatchLocked(false);
        }
    }

    private void drainPendingBatchLocked(boolean allowWhenClosed) {
        Long2ObjectOpenHashMap<byte[]> batch;
        synchronized (this.pendingLock) {
            if (this.pending.isEmpty()) {
                return;
            }
            batch = this.pending;
            this.pending = new Long2ObjectOpenHashMap<>();
            this.pendingBytes = 0L;
            this.flushingSnapshot = batch;
        }

        boolean committed = false;
        try {
            commitBatchToLmdb(batch, allowWhenClosed);
            committed = true;
        } finally {
            synchronized (this.pendingLock) {
                if (!committed) {
                    // Re-merge uncommitted entries beneath any newer writes so nothing is lost
                    long restoredBytes = 0L;
                    for (Long2ObjectMap.Entry<byte[]> entry : batch.long2ObjectEntrySet()) {
                        long k = entry.getLongKey();
                        if (!this.pending.containsKey(k)) {
                            byte[] v = entry.getValue();
                            this.pending.put(k, v);
                            if (v != DELETE_TOMBSTONE) {
                                restoredBytes += v.length;
                            }
                        }
                    }
                    this.pendingBytes += restoredBytes;
                }
                this.flushingSnapshot = null;
            }
        }
    }

    private void commitBatchToLmdb(Long2ObjectOpenHashMap<byte[]> batch, boolean allowWhenClosed) {
        if (batch.isEmpty()) {
            return;
        }
        long[] sortedKeys = batch.keySet().toLongArray();
        Arrays.sort(sortedKeys);

        int maxValLen = 0;
        for (long key : sortedKeys) {
            byte[] val = batch.get(key);
            if (val != DELETE_TOMBSTONE && val.length > maxValLen) {
                maxValLen = val.length;
            }
        }

        ByteBuffer stageBuf = maxValLen > 0 ? MemoryUtil.memAlloc(maxValLen) : null;
        try {
            final long stageAddr = stageBuf != null ? MemoryUtil.memAddress(stageBuf) : 0L;
            runWriteWithRetryLocked("commitBatch(" + sortedKeys.length + ")", allowWhenClosed, (stack, txn) -> {
                // Allocate key/MDBVal structs ONCE per txn (O(1) stack usage regardless of batch size)
                ByteBuffer keyBuf = stack.malloc(8);
                long keyAddr = MemoryUtil.memAddress(keyBuf);
                MDBVal kVal = MDBVal.malloc(stack).mv_data(keyBuf);
                MDBVal vVal = MDBVal.malloc(stack);

                for (long key : sortedKeys) {
                    MemoryUtil.memPutLong(keyAddr, key);
                    byte[] val = batch.get(key);
                    int rc;
                    if (val == DELETE_TOMBSTONE) {
                        rc = LMDB.mdb_del(txn, this.sectionDbi, kVal, null);
                        if (rc == LMDB.MDB_NOTFOUND) {
                            rc = 0;
                        }
                    } else if (val.length == 0) {
                        vVal.mv_data(null);
                        vVal.mv_size(0L);
                        rc = LMDB.mdb_put(txn, this.sectionDbi, kVal, vVal, 0);
                    } else {
                        UnsafeUtil.memcpy(val, val.length, stageAddr);
                        vVal.mv_data(MemoryUtil.memByteBuffer(stageAddr, val.length));
                        rc = LMDB.mdb_put(txn, this.sectionDbi, kVal, vVal, 0);
                    }
                    if (rc != 0) {
                        return rc;
                    }
                }
                return 0;
            });
        } finally {
            if (stageBuf != null) {
                MemoryUtil.memFree(stageBuf);
            }
        }
    }

    private void runWriteWithRetryLocked(String opName, boolean allowWhenClosed, WriteTxnBody body) {
        for (int attempt = 0; attempt < MAX_WRITE_ATTEMPTS; attempt++) {
            long mapSizeBefore;
            int rc;
            this.rwLock.readLock().lock();
            try {
                if (!allowWhenClosed && this.closed.get()) {
                    return;
                }
                mapSizeBefore = this.currentMapSize;
                rc = executeWriteTxn(body);
            } finally {
                this.rwLock.readLock().unlock();
            }

            if (rc == 0) {
                return;
            }
            if (rc == LMDB.MDB_MAP_FULL) {
                growMapSize(mapSizeBefore, allowWhenClosed);
                continue;
            }
            checkError(rc, opName);
        }
        throw new IllegalStateException("[voxy-lmdb-fix] " + opName + " exceeded max resize retries (" + MAX_WRITE_ATTEMPTS + ")");
    }

    private void runWriteWithRetry(String opName, WriteTxnBody body) {
        synchronized (this.writeMutex) {
            runWriteWithRetryLocked(opName, false, body);
        }
    }

    private int executeWriteTxn(WriteTxnBody body) {
        try (MemoryStack stack = MemoryStack.stackPush()) {
            PointerBuffer txnPtr = stack.mallocPointer(1);
            int beginRc = LMDB.mdb_txn_begin(this.env, 0L, 0, txnPtr);
            if (beginRc != 0) {
                return beginRc;
            }
            long txn = txnPtr.get(0);
            boolean commitCalled = false;
            try {
                int bodyRc = body.run(stack, txn);
                if (bodyRc != 0) {
                    return bodyRc;
                }
                commitCalled = true;
                return LMDB.mdb_txn_commit(txn);
            } finally {
                if (!commitCalled) {
                    LMDB.mdb_txn_abort(txn);
                }
            }
        }
    }

    private void growMapSize(long expectedOldSize, boolean allowWhenClosed) {
        this.rwLock.writeLock().lock();
        try {
            if ((!allowWhenClosed && this.closed.get()) || this.currentMapSize > expectedOldSize) {
                return;
            }
            long step = this.currentMapSize >= LARGE_MAP_THRESHOLD ? GROW_STEP_LARGE : GROW_STEP_SMALL;
            long nextSize = this.currentMapSize + step;
            checkError(LMDB.mdb_env_set_mapsize(this.env, nextSize), "mdb_env_set_mapsize");
            this.currentMapSize = nextSize;
            LOGGER.info("[voxy-lmdb-fix] Grew LMDB map size to {} MB", nextSize / (1024L * 1024L));
        } finally {
            this.rwLock.writeLock().unlock();
        }
    }

    @Override
    public MemoryBuffer getSectionData(long key, MemoryBuffer buffer) {
        byte[] buffered;
        synchronized (this.pendingLock) {
            buffered = this.pending.get(key);
            if (buffered == null) {
                Long2ObjectOpenHashMap<byte[]> snap = this.flushingSnapshot;
                if (snap != null) {
                    buffered = snap.get(key);
                }
            }
        }
        if (buffered != null) {
            if (buffered == DELETE_TOMBSTONE) {
                return null;
            }
            int len = buffered.length;
            if (len > buffer.size) {
                throw new IllegalStateException("[voxy-lmdb-fix] Buffered value size (" + len + ") exceeds MemoryBuffer size (" + buffer.size + ")");
            }
            if (len > 0) {
                UnsafeUtil.memcpy(buffered, len, buffer.address);
            }
            return buffer.subSize(len);
        }

        this.rwLock.readLock().lock();
        try {
            if (this.closed.get()) {
                return null;
            }
            try (MemoryStack stack = MemoryStack.stackPush()) {
                PointerBuffer txnPtr = stack.mallocPointer(1);
                checkError(LMDB.mdb_txn_begin(this.env, 0L, LMDB.MDB_RDONLY, txnPtr), "mdb_txn_begin (getSectionData)");
                long txn = txnPtr.get(0);
                try {
                    ByteBuffer keyBuf = stack.malloc(8);
                    MemoryUtil.memPutLong(MemoryUtil.memAddress(keyBuf), key);

                    MDBVal kVal = MDBVal.malloc(stack).mv_data(keyBuf);
                    MDBVal vVal = MDBVal.malloc(stack);

                    int rc = LMDB.mdb_get(txn, this.sectionDbi, kVal, vVal);
                    if (rc == LMDB.MDB_NOTFOUND) {
                        return null;
                    }
                    checkError(rc, "mdb_get (getSectionData)");

                    ByteBuffer data = vVal.mv_data();
                    if (data == null) {
                        return null;
                    }
                    int len = data.remaining();
                    if (len > buffer.size) {
                        throw new IllegalStateException("[voxy-lmdb-fix] Value size (" + len + ") exceeds MemoryBuffer size (" + buffer.size + ")");
                    }
                    UnsafeUtil.memcpy(MemoryUtil.memAddress(data), buffer.address, len);
                    return buffer.subSize(len);
                } finally {
                    LMDB.mdb_txn_abort(txn);
                }
            }
        } finally {
            this.rwLock.readLock().unlock();
        }
    }

    @Override
    public void setSectionData(long key, MemoryBuffer data) {
        if (data.size < 0L || data.size > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("[voxy-lmdb-fix] Invalid section data size: " + data.size);
        }
        int len = (int) data.size;
        byte[] copy = new byte[len];
        if (len > 0) {
            UnsafeUtil.memcpy(data.address, len, copy);
        }

        boolean shouldFlush;
        synchronized (this.pendingLock) {
            if (this.closed.get()) {
                return;
            }
            byte[] prev = this.pending.put(key, copy);
            if (prev != null && prev != DELETE_TOMBSTONE) {
                this.pendingBytes -= prev.length;
            }
            this.pendingBytes += len;
            shouldFlush = this.pending.size() >= BATCH_MAX_ENTRIES || this.pendingBytes >= BATCH_MAX_BYTES;
        }
        if (shouldFlush) {
            drainPendingBatch();
        }
    }

    @Override
    public void deleteSectionData(long key) {
        boolean shouldFlush;
        synchronized (this.pendingLock) {
            if (this.closed.get()) {
                return;
            }
            byte[] prev = this.pending.put(key, DELETE_TOMBSTONE);
            if (prev != null && prev != DELETE_TOMBSTONE) {
                this.pendingBytes -= prev.length;
            }
            shouldFlush = this.pending.size() >= BATCH_MAX_ENTRIES;
        }
        if (shouldFlush) {
            drainPendingBatch();
        }
    }

    @Override
    public void putIdMapping(int id, ByteBuffer data) {
        ByteBuffer directSlice;
        ByteBuffer tempAlloc = null;
        if (data.isDirect()) {
            directSlice = data.slice();
        } else {
            int len = data.remaining();
            tempAlloc = MemoryUtil.memAlloc(len);
            int oldPos = data.position();
            try {
                tempAlloc.put(data);
            } finally {
                data.position(oldPos);
            }
            tempAlloc.flip();
            directSlice = tempAlloc;
        }

        try {
            final ByteBuffer valueBuf = directSlice;
            runWriteWithRetry("putIdMapping", (stack, txn) -> {
                ByteBuffer keyBuf = stack.malloc(4);
                MemoryUtil.memPutInt(MemoryUtil.memAddress(keyBuf), id);

                MDBVal kVal = MDBVal.malloc(stack).mv_data(keyBuf);
                MDBVal vVal = MDBVal.malloc(stack).mv_data(valueBuf);
                return LMDB.mdb_put(txn, this.idMappingDbi, kVal, vVal, 0);
            });
        } finally {
            if (tempAlloc != null) {
                MemoryUtil.memFree(tempAlloc);
            }
        }
    }

    @Override
    public Int2ObjectOpenHashMap<byte[]> getIdMappingsData() {
        this.rwLock.readLock().lock();
        try {
            Int2ObjectOpenHashMap<byte[]> result = new Int2ObjectOpenHashMap<>();
            if (this.closed.get()) {
                return result;
            }
            try (MemoryStack stack = MemoryStack.stackPush()) {
                PointerBuffer txnPtr = stack.mallocPointer(1);
                checkError(LMDB.mdb_txn_begin(this.env, 0L, LMDB.MDB_RDONLY, txnPtr), "mdb_txn_begin (getIdMappingsData)");
                long txn = txnPtr.get(0);
                long cursor = 0L;
                try {
                    PointerBuffer cursorPtr = stack.mallocPointer(1);
                    checkError(LMDB.mdb_cursor_open(txn, this.idMappingDbi, cursorPtr), "mdb_cursor_open (getIdMappingsData)");
                    cursor = cursorPtr.get(0);

                    MDBVal kVal = MDBVal.malloc(stack);
                    MDBVal vVal = MDBVal.malloc(stack);

                    int rc = LMDB.mdb_cursor_get(cursor, kVal, vVal, LMDB.MDB_FIRST);
                    while (rc == 0) {
                        ByteBuffer keyBuf = kVal.mv_data();
                        ByteBuffer valBuf = vVal.mv_data();
                        int id = MemoryUtil.memGetInt(MemoryUtil.memAddress(keyBuf));
                        int len = valBuf != null ? valBuf.remaining() : 0;
                        byte[] bytes = new byte[len];
                        if (valBuf != null && len > 0) {
                            valBuf.get(bytes);
                        }
                        result.put(id, bytes);
                        rc = LMDB.mdb_cursor_get(cursor, kVal, vVal, LMDB.MDB_NEXT);
                    }
                    if (rc != LMDB.MDB_NOTFOUND) {
                        checkError(rc, "mdb_cursor_get (getIdMappingsData)");
                    }
                    return result;
                } finally {
                    if (cursor != 0L) {
                        LMDB.mdb_cursor_close(cursor);
                    }
                    LMDB.mdb_txn_abort(txn);
                }
            }
        } finally {
            this.rwLock.readLock().unlock();
        }
    }

    @Override
    public void iteratePositions(int level, LongConsumer consumer) {
        if (level != -1 && (level < 0 || level > 15)) {
            throw new IllegalArgumentException("[voxy-lmdb-fix] Invalid level for iteratePositions: " + level);
        }
        drainPendingBatch();
        this.rwLock.readLock().lock();
        try {
            if (this.closed.get()) {
                return;
            }
            try (MemoryStack stack = MemoryStack.stackPush()) {
                PointerBuffer txnPtr = stack.mallocPointer(1);
                checkError(LMDB.mdb_txn_begin(this.env, 0L, LMDB.MDB_RDONLY, txnPtr), "mdb_txn_begin (iteratePositions)");
                long txn = txnPtr.get(0);
                long cursor = 0L;
                try {
                    PointerBuffer cursorPtr = stack.mallocPointer(1);
                    checkError(LMDB.mdb_cursor_open(txn, this.sectionDbi, cursorPtr), "mdb_cursor_open (iteratePositions)");
                    cursor = cursorPtr.get(0);

                    MDBVal kVal = MDBVal.malloc(stack);
                    MDBVal vVal = MDBVal.malloc(stack);

                    int rc;
                    if (level == -1) {
                        rc = LMDB.mdb_cursor_get(cursor, kVal, vVal, LMDB.MDB_FIRST);
                    } else {
                        long startKey = Integer.toUnsignedLong(level) << 60;
                        ByteBuffer keyBuf = stack.malloc(8);
                        MemoryUtil.memPutLong(MemoryUtil.memAddress(keyBuf), startKey);
                        kVal.mv_data(keyBuf);
                        rc = LMDB.mdb_cursor_get(cursor, kVal, vVal, LMDB.MDB_SET_RANGE);
                    }

                    while (rc == 0) {
                        long pos = MemoryUtil.memGetLong(MemoryUtil.memAddress(kVal.mv_data()));
                        if (level != -1 && ((int) ((pos >>> 60) & 0xFL)) != level) {
                            break;
                        }
                        consumer.accept(pos);
                        rc = LMDB.mdb_cursor_get(cursor, kVal, vVal, LMDB.MDB_NEXT);
                    }
                    if (rc != 0 && rc != LMDB.MDB_NOTFOUND) {
                        checkError(rc, "mdb_cursor_get (iteratePositions)");
                    }
                } finally {
                    if (cursor != 0L) {
                        LMDB.mdb_cursor_close(cursor);
                    }
                    LMDB.mdb_txn_abort(txn);
                }
            }
        } finally {
            this.rwLock.readLock().unlock();
        }
    }

    @Override
    public void flush() {
        drainPendingBatch();
        this.rwLock.readLock().lock();
        try {
            if (!this.closed.get()) {
                checkError(LMDB.mdb_env_sync(this.env, true), "mdb_env_sync (flush)");
            }
        } finally {
            this.rwLock.readLock().unlock();
        }
    }

    @Override
    public void close() {
        this.flusher.shutdown();
        synchronized (this.writeMutex) {
            boolean alreadyClosed;
            synchronized (this.pendingLock) {
                alreadyClosed = !this.closed.compareAndSet(false, true);
            }
            if (alreadyClosed) {
                return;
            }
            try {
                drainPendingBatchLocked(true);
            } catch (Throwable t) {
                LOGGER.error("[voxy-lmdb-fix] Failed to flush final pending batch during close", t);
            }
            this.rwLock.writeLock().lock();
            try {
                int syncRc = LMDB.mdb_env_sync(this.env, true);
                if (syncRc != 0) {
                    LOGGER.warn("[voxy-lmdb-fix] mdb_env_sync during close failed: {} ({})", syncRc, LMDB.mdb_strerror(syncRc));
                }
                LMDB.mdb_dbi_close(this.env, this.sectionDbi);
                LMDB.mdb_dbi_close(this.env, this.idMappingDbi);
                LMDB.mdb_env_close(this.env);
                LOGGER.info("[voxy-lmdb-fix] Closed LMDB storage cleanly");
            } finally {
                this.rwLock.writeLock().unlock();
            }
        }
        this.flusher.shutdownNow();
    }

    private static void checkError(int rc, String context) {
        if (rc != 0) {
            throw new IllegalStateException("[voxy-lmdb-fix] " + context + " failed: code=" + rc + " (" + LMDB.mdb_strerror(rc) + ")");
        }
    }

    @FunctionalInterface
    private interface WriteTxnBody {
        int run(MemoryStack stack, long txn);
    }
}
