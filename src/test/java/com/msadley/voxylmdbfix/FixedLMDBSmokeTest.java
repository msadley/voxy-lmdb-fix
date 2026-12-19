package com.msadley.voxylmdbfix;

import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import me.cortex.voxy.common.util.MemoryBuffer;
import me.cortex.voxy.common.util.UnsafeUtil;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

public class FixedLMDBSmokeTest {
    private static final int SECTION_COUNT = 20_000;
    private static final int SECTION_SIZE = 4096;
    private static final int ID_MAPPING_COUNT = 50;

    private static long makeKey(int level, int index) {
        return (Integer.toUnsignedLong(level) << 60) | Integer.toUnsignedLong(index);
    }

    private static byte[] makePayload(long key, int size) {
        return makePayload(key, size, 0);
    }

    private static byte[] makePayload(long key, int size, int salt) {
        byte[] out = new byte[size];
        byte seed = (byte) ((key ^ (key >>> 16) ^ (key >>> 60) ^ salt) & 0xFF);
        for (int i = 0; i < size; i++) {
            out[i] = (byte) (seed + (i * 31));
        }
        return out;
    }

    private static void verifySection(FixedLMDBStorageBackend db, long key, MemoryBuffer readBuf, byte[] scratch, int salt) {
        MemoryBuffer res = db.getSectionData(key, readBuf.createUntrackedUnfreeableReference());
        if (res == null) {
            throw new AssertionError("Missing key: " + Long.toUnsignedString(key, 16));
        }
        if (res.size != SECTION_SIZE) {
            throw new AssertionError("Unexpected size for key " + Long.toUnsignedString(key, 16) + ": " + res.size);
        }
        UnsafeUtil.memcpy(res.address, SECTION_SIZE, scratch);
        byte[] expected = makePayload(key, SECTION_SIZE, salt);
        if (!Arrays.equals(scratch, expected)) {
            throw new AssertionError("Payload mismatch for key " + Long.toUnsignedString(key, 16));
        }
    }

    private static void verifySection(FixedLMDBStorageBackend db, long key, MemoryBuffer readBuf, byte[] scratch) {
        verifySection(db, key, readBuf, scratch, 0);
    }

    private static void deleteRecursive(Path dir) throws Exception {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).map(Path::toFile).forEach(File::delete);
        }
    }

    public static void main(String[] args) throws Exception {
        Path tempDir = Files.createTempDirectory("voxy-lmdb-fix-smoke-");
        try {
            MemoryBuffer writeBuf = new MemoryBuffer(SECTION_SIZE);
            MemoryBuffer readBuf = new MemoryBuffer(SECTION_SIZE * 2L);
            byte[] scratch = new byte[SECTION_SIZE];

            // 0. Coalesced write-batching read-through, overwrite, uncommitted delete, and timer auto-flush
            Path batchDir = Files.createTempDirectory("voxy-lmdb-fix-batch-");
            try {
                FixedLMDBStorageBackend batchDb = new FixedLMDBStorageBackend(batchDir.toString());
                long kOverwrite = makeKey(5, 1);
                long kDelete = makeKey(5, 2);

                // Read-through uncommitted write
                UnsafeUtil.memcpy(makePayload(kOverwrite, SECTION_SIZE, 1), writeBuf.address);
                batchDb.setSectionData(kOverwrite, writeBuf);
                verifySection(batchDb, kOverwrite, readBuf, scratch, 1);

                // Overwrite uncommitted write
                UnsafeUtil.memcpy(makePayload(kOverwrite, SECTION_SIZE, 2), writeBuf.address);
                batchDb.setSectionData(kOverwrite, writeBuf);
                verifySection(batchDb, kOverwrite, readBuf, scratch, 2);

                // Delete uncommitted key
                UnsafeUtil.memcpy(makePayload(kDelete, SECTION_SIZE, 3), writeBuf.address);
                batchDb.setSectionData(kDelete, writeBuf);
                verifySection(batchDb, kDelete, readBuf, scratch, 3);
                batchDb.deleteSectionData(kDelete);
                if (batchDb.getSectionData(kDelete, readBuf.createUntrackedUnfreeableReference()) != null) {
                    throw new AssertionError("Deleted uncommitted key still visible before flush!");
                }

                // Write 5 keys (< 128 threshold), verify iteratePositions sees them without explicit flush()
                for (int i = 0; i < 5; i++) {
                    long k = makeKey(6, 100 + i);
                    UnsafeUtil.memcpy(makePayload(k, SECTION_SIZE, i), writeBuf.address);
                    batchDb.setSectionData(k, writeBuf);
                }
                AtomicInteger lvl6Count = new AtomicInteger();
                batchDb.iteratePositions(6, pos -> lvl6Count.incrementAndGet());
                if (lvl6Count.get() != 5) {
                    throw new AssertionError("iteratePositions(6) expected 5 pending keys, got " + lvl6Count.get());
                }

                // Timer auto-flush check (write 3 more keys < threshold, sleep 150ms, verify present after reopen)
                for (int i = 0; i < 3; i++) {
                    long k = makeKey(8, 200 + i);
                    UnsafeUtil.memcpy(makePayload(k, SECTION_SIZE, 9 + i), writeBuf.address);
                    batchDb.setSectionData(k, writeBuf);
                }
                Thread.sleep(150L);
                batchDb.flush();
                if (batchDb.getSectionData(kDelete, readBuf.createUntrackedUnfreeableReference()) != null) {
                    throw new AssertionError("Deleted uncommitted key reappeared after flush!");
                }
                batchDb.close();

                FixedLMDBStorageBackend batchReopen = new FixedLMDBStorageBackend(batchDir.toString());
                try {
                    verifySection(batchReopen, kOverwrite, readBuf, scratch, 2);
                    if (batchReopen.getSectionData(kDelete, readBuf.createUntrackedUnfreeableReference()) != null) {
                        throw new AssertionError("Deleted key present after reopen!");
                    }
                    for (int i = 0; i < 3; i++) {
                        verifySection(batchReopen, makeKey(8, 200 + i), readBuf, scratch, 9 + i);
                    }
                } finally {
                    batchReopen.close();
                }
            } finally {
                deleteRecursive(batchDir);
            }

            long t0 = System.nanoTime();
            long[] keys = new long[SECTION_COUNT];
            int[] expectedByLevel = new int[3];
            for (int i = 0; i < SECTION_COUNT; i++) {
                int level = i % 3;
                keys[i] = makeKey(level, i);
                expectedByLevel[level]++;
            }

            FixedLMDBStorageBackend db = new FixedLMDBStorageBackend(tempDir.toString());

            // 1. Burst write 20k x 4KB (~80MB) to force MDB_MAP_FULL auto-grow inside batch commits
            for (int i = 0; i < SECTION_COUNT; i++) {
                byte[] payload = makePayload(keys[i], SECTION_SIZE);
                UnsafeUtil.memcpy(payload, writeBuf.address);
                db.setSectionData(keys[i], writeBuf);
            }
            db.flush();
            long tWrite = System.nanoTime();

            File dataMdb = tempDir.resolve("data.mdb").toFile();
            if (!dataMdb.isFile() || dataMdb.length() <= 64L * 1024L * 1024L) {
                throw new AssertionError("Expected data.mdb to grow past 64 MB, got: " + dataMdb.length());
            }

            // 2. Write 50 ID mappings (mix of direct and heap ByteBuffers)
            byte[][] expectedMappings = new byte[ID_MAPPING_COUNT][];
            for (int i = 0; i < ID_MAPPING_COUNT; i++) {
                byte[] bytes = ("minecraft:block_state_" + i + "_extra").getBytes();
                expectedMappings[i] = bytes;
                ByteBuffer bb = (i % 2 == 0) ? ByteBuffer.allocateDirect(bytes.length) : ByteBuffer.allocate(bytes.length);
                bb.put(bytes);
                bb.flip();
                int beforePos = bb.position();
                db.putIdMapping(i + 1, bb);
                if (bb.position() != beforePos) {
                    throw new AssertionError("putIdMapping mutated caller ByteBuffer position for id=" + (i + 1));
                }
            }
            Int2ObjectOpenHashMap<byte[]> loadedMappings = db.getIdMappingsData();
            if (loadedMappings.size() != ID_MAPPING_COUNT) {
                throw new AssertionError("Expected " + ID_MAPPING_COUNT + " id mappings, got " + loadedMappings.size());
            }
            for (int i = 0; i < ID_MAPPING_COUNT; i++) {
                byte[] got = loadedMappings.get(i + 1);
                if (!Arrays.equals(expectedMappings[i], got)) {
                    throw new AssertionError("ID mapping mismatch for id=" + (i + 1));
                }
            }

            // 3. Delete 10 existing keys and 5 missing keys (without explicit flush before iteratePositions)
            for (int i = 0; i < 10; i++) {
                db.deleteSectionData(keys[i]);
                expectedByLevel[i % 3]--;
                if (db.getSectionData(keys[i], readBuf.createUntrackedUnfreeableReference()) != null) {
                    throw new AssertionError("Deleted key still present: " + i);
                }
            }
            for (int i = 0; i < 5; i++) {
                db.deleteSectionData(makeKey(9, 999_000 + i));
            }

            // 4. Verify iteratePositions(-1), (0), (1), (2), and empty (7) automatically drain pending deletes
            AtomicInteger allCount = new AtomicInteger();
            db.iteratePositions(-1, pos -> allCount.incrementAndGet());
            if (allCount.get() != SECTION_COUNT - 10) {
                throw new AssertionError("iteratePositions(-1) expected " + (SECTION_COUNT - 10) + ", got " + allCount.get());
            }
            for (int lvl = 0; lvl < 3; lvl++) {
                final int expectedLvl = lvl;
                AtomicInteger cnt = new AtomicInteger();
                db.iteratePositions(lvl, pos -> {
                    int actualLvl = (int) ((pos >>> 60) & 0xFL);
                    if (actualLvl != expectedLvl) {
                        throw new AssertionError("Wrong level in iteratePositions(" + expectedLvl + "): got " + actualLvl);
                    }
                    cnt.incrementAndGet();
                });
                if (cnt.get() != expectedByLevel[lvl]) {
                    throw new AssertionError("iteratePositions(" + lvl + ") expected " + expectedByLevel[lvl] + ", got " + cnt.get());
                }
            }
            AtomicInteger emptyCount = new AtomicInteger();
            db.iteratePositions(7, pos -> emptyCount.incrementAndGet());
            if (emptyCount.get() != 0) {
                throw new AssertionError("iteratePositions(7) expected 0, got " + emptyCount.get());
            }

            // 5. Concurrent reads (4 threads) + concurrent writer (1 thread writing 2,000 extra keys)
            long tReadStart = System.nanoTime();
            ExecutorService pool = Executors.newFixedThreadPool(5);
            AtomicBoolean writerDone = new AtomicBoolean(false);
            try {
                List<Future<Void>> futures = new ArrayList<>();
                futures.add(pool.submit(() -> {
                    MemoryBuffer tWriteBuf = new MemoryBuffer(SECTION_SIZE);
                    try {
                        for (int i = 0; i < 2_000; i++) {
                            long k = makeKey(10, 700_000 + i);
                            UnsafeUtil.memcpy(makePayload(k, SECTION_SIZE, 42), tWriteBuf.address);
                            db.setSectionData(k, tWriteBuf);
                        }
                    } finally {
                        tWriteBuf.free();
                        writerDone.set(true);
                    }
                    return null;
                }));
                for (int t = 0; t < 4; t++) {
                    final int threadId = t;
                    Callable<Void> task = () -> {
                        Random rng = new Random(1337L + threadId);
                        MemoryBuffer tReadBuf = new MemoryBuffer(SECTION_SIZE * 2L);
                        byte[] tScratch = new byte[SECTION_SIZE];
                        try {
                            for (int r = 0; r < 5_000; r++) {
                                int idx = 10 + rng.nextInt(SECTION_COUNT - 10);
                                verifySection(db, keys[idx], tReadBuf, tScratch);
                            }
                        } finally {
                            tReadBuf.free();
                        }
                        return null;
                    };
                    futures.add(pool.submit(task));
                }
                for (Future<Void> f : futures) {
                    f.get();
                }
            } finally {
                pool.shutdownNow();
            }
            long tReadEnd = System.nanoTime();

            // 6. Close (implicitly drains final batch), reopen grown data.mdb, verify & write 100 more
            db.close();

            FixedLMDBStorageBackend reopened = new FixedLMDBStorageBackend(tempDir.toString());
            try {
                for (int i = 10; i < 210; i++) {
                    verifySection(reopened, keys[i], readBuf, scratch);
                }
                for (int i = 0; i < 2_000; i += 200) {
                    verifySection(reopened, makeKey(10, 700_000 + i), readBuf, scratch, 42);
                }
                Int2ObjectOpenHashMap<byte[]> reopenedMappings = reopened.getIdMappingsData();
                if (reopenedMappings.size() != ID_MAPPING_COUNT) {
                    throw new AssertionError("Reopened ID mapping count mismatch: " + reopenedMappings.size());
                }
                for (int i = 0; i < 100; i++) {
                    long extraKey = makeKey(4, 500_000 + i);
                    UnsafeUtil.memcpy(makePayload(extraKey, SECTION_SIZE), writeBuf.address);
                    reopened.setSectionData(extraKey, writeBuf);
                    verifySection(reopened, extraKey, readBuf, scratch);
                }
                reopened.flush();
            } finally {
                reopened.close();
            }

            writeBuf.free();
            readBuf.free();

            double writeMs = (tWrite - t0) / 1e6;
            double readMs = (tReadEnd - tReadStart) / 1e6;
            System.out.printf(
                    "SMOKE_TEST_PASSED: wrote=%d sections (data.mdb=%.1f MB) in %.0f ms, 20k concurrent reads + 2k concurrent writes in %.0f ms, batch/read-through/timer/reopen OK%n",
                    SECTION_COUNT,
                    dataMdb.length() / (1024.0 * 1024.0),
                    writeMs,
                    readMs
            );
        } finally {
            deleteRecursive(tempDir);
        }
    }
}
