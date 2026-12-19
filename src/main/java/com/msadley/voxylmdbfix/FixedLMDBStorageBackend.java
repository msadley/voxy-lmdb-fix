package com.msadley.voxylmdbfix;

import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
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

    // Directory mode (no MDB_NOSUBDIR): path holds data.mdb + lock.mdb
    private static final int OPEN_FLAGS = LMDB.MDB_NOSYNC | LMDB.MDB_NOMETASYNC | LMDB.MDB_NOTLS;
    // Native-endian unsigned integer keys (8-byte section positions, 4-byte ID mappings)
    private static final int DBI_FLAGS = LMDB.MDB_CREATE | LMDB.MDB_INTEGERKEY;

    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
    private final Object writeMutex = new Object();
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private final long env;
    private final int sectionDbi;
    private final int idMappingDbi;
    private volatile long currentMapSize;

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
            success = true;

            LOGGER.info(
                    "[voxy-lmdb-fix] Opened LMDB storage at {} (mapSize={} MB, flags=NOSYNC|NOMETASYNC|NOTLS)",
                    dir.getAbsolutePath(),
                    this.currentMapSize / (1024L * 1024L)
            );
        } finally {
            if (!success && createdEnv != 0L) {
                LMDB.mdb_env_close(createdEnv);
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

    private void runWriteWithRetry(String opName, WriteTxnBody body) {
        synchronized (this.writeMutex) {
            for (int attempt = 0; attempt < MAX_WRITE_ATTEMPTS; attempt++) {
                long mapSizeBefore;
                int rc;
                this.rwLock.readLock().lock();
                try {
                    if (this.closed.get()) {
                        return;
                    }
                    mapSizeBefore = this.currentMapSize;
                    rc = executeWriteTxn(opName, body);
                } finally {
                    this.rwLock.readLock().unlock();
                }

                if (rc == 0) {
                    return;
                }
                if (rc == LMDB.MDB_MAP_FULL) {
                    growMapSize(mapSizeBefore);
                    continue;
                }
                checkError(rc, opName);
            }
            throw new IllegalStateException("[voxy-lmdb-fix] " + opName + " exceeded max resize retries (" + MAX_WRITE_ATTEMPTS + ")");
        }
    }

    private int executeWriteTxn(String opName, WriteTxnBody body) {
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

    private void growMapSize(long expectedOldSize) {
        this.rwLock.writeLock().lock();
        try {
            if (this.closed.get() || this.currentMapSize > expectedOldSize) {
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
        runWriteWithRetry("setSectionData", (stack, txn) -> {
            ByteBuffer keyBuf = stack.malloc(8);
            MemoryUtil.memPutLong(MemoryUtil.memAddress(keyBuf), key);

            MDBVal kVal = MDBVal.malloc(stack).mv_data(keyBuf);
            MDBVal vVal = MDBVal.malloc(stack).mv_data(MemoryUtil.memByteBuffer(data.address, len));
            return LMDB.mdb_put(txn, this.sectionDbi, kVal, vVal, 0);
        });
    }

    @Override
    public void deleteSectionData(long key) {
        runWriteWithRetry("deleteSectionData", (stack, txn) -> {
            ByteBuffer keyBuf = stack.malloc(8);
            MemoryUtil.memPutLong(MemoryUtil.memAddress(keyBuf), key);

            MDBVal kVal = MDBVal.malloc(stack).mv_data(keyBuf);
            int rc = LMDB.mdb_del(txn, this.sectionDbi, kVal, null);
            return rc == LMDB.MDB_NOTFOUND ? 0 : rc;
        });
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
        synchronized (this.writeMutex) {
            this.rwLock.writeLock().lock();
            try {
                if (!this.closed.compareAndSet(false, true)) {
                    return;
                }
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
