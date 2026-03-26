/*
 * Copyright 2025 PixelsDB.
 *
 * This file is part of Pixels.
 *
 * Pixels is free software: you can redistribute it and/or modify
 * it under the terms of the Affero GNU General Public License as
 * published by the Free Software Foundation, either version 3 of
 * the License, or (at your option) any later version.
 *
 * Pixels is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * Affero GNU General Public License for more details.
 *
 * You should have received a copy of the Affero GNU General Public
 * License along with Pixels.  If not, see
 * <https://www.gnu.org/licenses/>.
 */
package io.pixelsdb.pixels.index.critbit;

import com.google.protobuf.ByteString;
import io.pixelsdb.pixels.common.exception.MainIndexException;
import io.pixelsdb.pixels.common.exception.SinglePointIndexException;
import io.pixelsdb.pixels.index.IndexProto;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.*;

/**
 * Extensive Unit tests for CritBitIndex.
 * Tests all public interfaces with both unique and non-unique indexes.
 *
 * @author hank
 * @create 2025-03-24
 */
public class TestCritBitIndex
{
    private static final long TABLE_ID = 1L;
    private static final long INDEX_ID = 1L;

    private CritBitIndex uniqueIndex;
    private CritBitIndex nonUniqueIndex;

    @Before
    public void setUp()
    {
        uniqueIndex = new CritBitIndex(TABLE_ID, INDEX_ID, true);
        nonUniqueIndex = new CritBitIndex(TABLE_ID, INDEX_ID + 1, false);
    }

    @After
    public void tearDown() throws SinglePointIndexException
    {
        if (uniqueIndex != null)
        {
            uniqueIndex.closeAndRemove();
        }
        if (nonUniqueIndex != null)
        {
            nonUniqueIndex.closeAndRemove();
        }
    }

    private IndexProto.IndexKey createIndexKey(String keyValue, long timestamp)
    {
        return IndexProto.IndexKey.newBuilder()
                .setIndexId(INDEX_ID)
                .setKey(ByteString.copyFromUtf8(keyValue))
                .setTimestamp(timestamp)
                .build();
    }

    private IndexProto.PrimaryIndexEntry createPrimaryEntry(String keyValue, long timestamp, long rowId)
    {
        return IndexProto.PrimaryIndexEntry.newBuilder()
                .setIndexKey(createIndexKey(keyValue, timestamp))
                .setRowId(rowId)
                .setRowLocation(IndexProto.RowLocation.newBuilder().setFileId(50L).setRgId(0).setRgRowOffset(100).build())
                .build();
    }

    private IndexProto.SecondaryIndexEntry createSecondaryEntry(String keyValue, long timestamp, long rowId)
    {
        return IndexProto.SecondaryIndexEntry.newBuilder()
                .setIndexKey(createIndexKey(keyValue, timestamp))
                .setRowId(rowId)
                .build();
    }

    @Test
    public void testPerformance() throws SinglePointIndexException
    {
        final long totalEntries = 100000000L;
        final int batchSize = 1000000;
        long putTime = 0L;
        long updateTime = 0L;
        long deleteTime = 0L;
        for (long batchStart = 0; batchStart < totalEntries; batchStart += batchSize)
        {
            long batchEnd = Math.min(batchStart + batchSize, totalEntries);
            long startTime = System.currentTimeMillis();
            for (long i = batchStart; i < batchEnd; ++i)
            {
                IndexProto.IndexKey key = createIndexKey("key" + i, 1000L);
                uniqueIndex.putEntry(key, i);
            }
            putTime += System.currentTimeMillis() - startTime;
            startTime = System.currentTimeMillis();
            for (long i = batchStart; i < batchEnd; ++i)
            {
                IndexProto.IndexKey key = createIndexKey("key" + i, 1001L);
                uniqueIndex.updatePrimaryEntry(key, i + 1);
            }
            updateTime += System.currentTimeMillis() - startTime;
            List<IndexProto.IndexKey> indexKeys = new ArrayList<>((int) (batchEnd - batchStart));
            startTime = System.currentTimeMillis();
            for (long i = batchStart; i < batchEnd; ++i)
            {
                IndexProto.IndexKey key = createIndexKey("key" + i, 1002L);
                indexKeys.add(key);
                uniqueIndex.deleteEntry(key);
            }
            deleteTime += System.currentTimeMillis() - startTime;
            uniqueIndex.purgeEntries(indexKeys);
        }
        System.out.println("put 100M entries in: " + putTime + " ms");
        System.out.println("update 100M entries in: " + updateTime + " ms");
        System.out.println("delete 100M entries in: " + deleteTime + " ms");
    }

    @Test
    public void testBasicProperties()
    {
        assertEquals(TABLE_ID, uniqueIndex.getTableId());
        assertEquals(INDEX_ID, uniqueIndex.getIndexId());
        assertTrue(uniqueIndex.isUnique());
        assertFalse(nonUniqueIndex.isUnique());
    }

    @Test
    public void testUniqueIndexPutAndGet() throws SinglePointIndexException
    {
        IndexProto.IndexKey key1 = createIndexKey("key1", 1000L);
        long rowId1 = 1L;

        assertTrue(uniqueIndex.putEntry(key1, rowId1));
        assertEquals(rowId1, uniqueIndex.getUniqueRowId(key1));

        IndexProto.IndexKey key1Later = createIndexKey("key1", 2000L);
        assertEquals(rowId1, uniqueIndex.getUniqueRowId(key1Later));

        IndexProto.IndexKey nonExistentKey = createIndexKey("non-existent", 1000L);
        assertEquals(-1L, uniqueIndex.getUniqueRowId(nonExistentKey));
    }

    @Test
    public void testNonUniqueIndexPutAndGet() throws SinglePointIndexException
    {
        IndexProto.IndexKey key1 = createIndexKey("key1", 1000L);
        long rowId1 = 1L;
        long rowId2 = 2L;

        assertTrue(nonUniqueIndex.putEntry(key1, rowId1));
        List<Long> rowIds = nonUniqueIndex.getRowIds(key1);
        assertEquals(1, rowIds.size());
        assertEquals(rowId1, (long) rowIds.get(0));

        assertTrue(nonUniqueIndex.putEntry(key1, rowId2));
        rowIds = nonUniqueIndex.getRowIds(key1);
        assertEquals(2, rowIds.size());
        assertTrue(rowIds.contains(rowId1));
        assertTrue(rowIds.contains(rowId2));

        IndexProto.IndexKey nonExistentKey = createIndexKey("non-existent", 1000L);
        assertTrue(nonUniqueIndex.getRowIds(nonExistentKey).isEmpty());
    }

    @Test
    public void testMVCCFunctionality() throws SinglePointIndexException
    {
        String keyValue = "mvcc_key";

        IndexProto.IndexKey keyV1 = createIndexKey(keyValue, 1000L);
        IndexProto.IndexKey keyV2 = createIndexKey(keyValue, 2000L);
        IndexProto.IndexKey keyV3 = createIndexKey(keyValue, 3000L);

        long rowIdV1 = 1L;
        long rowIdV2 = 2L;
        long rowIdV3 = 3L;

        uniqueIndex.putEntry(keyV1, rowIdV1);
        uniqueIndex.putEntry(keyV2, rowIdV2);
        uniqueIndex.putEntry(keyV3, rowIdV3);

        assertEquals(rowIdV1, uniqueIndex.getUniqueRowId(createIndexKey(keyValue, 1000L)));
        assertEquals(rowIdV1, uniqueIndex.getUniqueRowId(createIndexKey(keyValue, 1500L)));
        assertEquals(rowIdV2, uniqueIndex.getUniqueRowId(createIndexKey(keyValue, 2000L)));
        assertEquals(rowIdV2, uniqueIndex.getUniqueRowId(createIndexKey(keyValue, 2500L)));
        assertEquals(rowIdV3, uniqueIndex.getUniqueRowId(createIndexKey(keyValue, 3000L)));
        assertEquals(rowIdV3, uniqueIndex.getUniqueRowId(createIndexKey(keyValue, 3500L)));
    }

    @Test
    public void testPutPrimaryEntries() throws SinglePointIndexException, MainIndexException
    {
        List<IndexProto.PrimaryIndexEntry> entries = Arrays.asList(
                createPrimaryEntry("key1", 1000L, 1L),
                createPrimaryEntry("key2", 1000L, 2L),
                createPrimaryEntry("key3", 1000L, 3L)
        );

        assertTrue(uniqueIndex.putPrimaryEntries(entries));

        assertEquals(1L, uniqueIndex.getUniqueRowId(createIndexKey("key1", 1000L)));
        assertEquals(2L, uniqueIndex.getUniqueRowId(createIndexKey("key2", 1000L)));
        assertEquals(3L, uniqueIndex.getUniqueRowId(createIndexKey("key3", 1000L)));
    }

    @Test
    public void testPutSecondaryEntriesUnique() throws SinglePointIndexException
    {
        List<IndexProto.SecondaryIndexEntry> entries = Arrays.asList(
                createSecondaryEntry("key1", 1000L, 1L),
                createSecondaryEntry("key2", 1000L, 2L),
                createSecondaryEntry("key3", 1000L, 3L)
        );

        assertTrue(uniqueIndex.putSecondaryEntries(entries));

        assertEquals(1L, uniqueIndex.getUniqueRowId(createIndexKey("key1", 1000L)));
        assertEquals(2L, uniqueIndex.getUniqueRowId(createIndexKey("key2", 1000L)));
        assertEquals(3L, uniqueIndex.getUniqueRowId(createIndexKey("key3", 1000L)));
    }

    @Test
    public void testPutSecondaryEntriesNonUnique() throws SinglePointIndexException
    {
        List<IndexProto.SecondaryIndexEntry> entries = Arrays.asList(
                createSecondaryEntry("key1", 1000L, 1L),
                createSecondaryEntry("key1", 1000L, 2L),
                createSecondaryEntry("key2", 1000L, 3L)
        );

        assertTrue(nonUniqueIndex.putSecondaryEntries(entries));

        List<Long> key1RowIds = nonUniqueIndex.getRowIds(createIndexKey("key1", 1000L));
        assertEquals(2, key1RowIds.size());
        assertTrue(key1RowIds.contains(1L));
        assertTrue(key1RowIds.contains(2L));

        List<Long> key2RowIds = nonUniqueIndex.getRowIds(createIndexKey("key2", 1000L));
        assertEquals(1, key2RowIds.size());
        assertEquals(3L, (long) key2RowIds.get(0));
    }

    @Test
    public void testUpdatePrimaryEntry() throws SinglePointIndexException
    {
        IndexProto.IndexKey key = createIndexKey("key1", 1000L);
        long initialRowId = 1L;
        long updatedRowId = 2L;

        uniqueIndex.putEntry(key, initialRowId);
        assertEquals(initialRowId, uniqueIndex.getUniqueRowId(key));

        long previousRowId = uniqueIndex.updatePrimaryEntry(key, updatedRowId);
        assertEquals(initialRowId, previousRowId);
        assertEquals(updatedRowId, uniqueIndex.getUniqueRowId(key));
    }

    @Test
    public void testUpdateSecondaryEntryUnique() throws SinglePointIndexException
    {
        IndexProto.IndexKey key = createIndexKey("key1", 1000L);
        long initialRowId = 1L;
        long updatedRowId = 2L;

        uniqueIndex.putEntry(key, initialRowId);
        assertEquals(initialRowId, uniqueIndex.getUniqueRowId(key));

        List<Long> previousRowIds = uniqueIndex.updateSecondaryEntry(key, updatedRowId);
        assertEquals(1, previousRowIds.size());
        assertEquals(initialRowId, (long) previousRowIds.get(0));
        assertEquals(updatedRowId, uniqueIndex.getUniqueRowId(key));
    }

    @Test
    public void testUpdateSecondaryEntryNonUnique() throws SinglePointIndexException
    {
        IndexProto.IndexKey key = createIndexKey("key1", 1000L);

        nonUniqueIndex.putEntry(key, 1L);
        nonUniqueIndex.putEntry(key, 2L);
        nonUniqueIndex.putEntry(key, 3L);

        List<Long> initialRowIds = nonUniqueIndex.getRowIds(key);
        assertEquals(3, initialRowIds.size());

        List<Long> previousRowIds = nonUniqueIndex.updateSecondaryEntry(key, 4L);
        assertEquals(3, previousRowIds.size());

        List<Long> updatedRowIds = nonUniqueIndex.getRowIds(key);
        assertEquals(4, updatedRowIds.size());
        assertTrue(updatedRowIds.contains(4L));
    }

    @Test
    public void testDeleteUniqueEntry() throws SinglePointIndexException
    {
        IndexProto.IndexKey key = createIndexKey("key1", 1000L);
        long rowId = 1L;

        uniqueIndex.putEntry(key, rowId);
        assertEquals(rowId, uniqueIndex.getUniqueRowId(key));

        long deletedRowId = uniqueIndex.deleteUniqueEntry(key);
        assertEquals(rowId, deletedRowId);

        assertEquals(-1L, uniqueIndex.getUniqueRowId(key));
    }

    @Test
    public void testDeleteEntryUnique() throws SinglePointIndexException
    {
        IndexProto.IndexKey key = createIndexKey("key1", 1000L);
        long rowId = 1L;

        uniqueIndex.putEntry(key, rowId);
        assertEquals(rowId, uniqueIndex.getUniqueRowId(key));

        List<Long> deletedRowIds = uniqueIndex.deleteEntry(key);
        assertEquals(1, deletedRowIds.size());
        assertEquals(rowId, (long) deletedRowIds.get(0));

        assertEquals(-1L, uniqueIndex.getUniqueRowId(key));
    }

    @Test
    public void testDeleteEntryNonUnique() throws SinglePointIndexException
    {
        IndexProto.IndexKey key = createIndexKey("key1", 1000L);

        nonUniqueIndex.putEntry(key, 1L);
        nonUniqueIndex.putEntry(key, 2L);
        nonUniqueIndex.putEntry(key, 3L);

        List<Long> initialRowIds = nonUniqueIndex.getRowIds(key);
        assertEquals(3, initialRowIds.size());

        List<Long> deletedRowIds = nonUniqueIndex.deleteEntry(key);
        assertEquals(3, deletedRowIds.size());
        assertTrue(deletedRowIds.contains(1L));
        assertTrue(deletedRowIds.contains(2L));
        assertTrue(deletedRowIds.contains(3L));

        List<Long> currentRowIds = nonUniqueIndex.getRowIds(key);
        assertTrue(currentRowIds.isEmpty());
    }

    @Test
    public void testDeleteEntriesUnique() throws SinglePointIndexException
    {
        List<IndexProto.IndexKey> keys = Arrays.asList(
                createIndexKey("key1", 1000L),
                createIndexKey("key2", 1000L),
                createIndexKey("key3", 1000L)
        );

        uniqueIndex.putEntry(keys.get(0), 1L);
        uniqueIndex.putEntry(keys.get(1), 2L);
        uniqueIndex.putEntry(keys.get(2), 3L);

        List<Long> deletedRowIds = uniqueIndex.deleteEntries(keys);
        assertEquals(3, deletedRowIds.size());
        assertTrue(deletedRowIds.contains(1L));
        assertTrue(deletedRowIds.contains(2L));
        assertTrue(deletedRowIds.contains(3L));

        for (IndexProto.IndexKey key : keys)
        {
            assertEquals(-1L, uniqueIndex.getUniqueRowId(key));
        }
    }

    @Test
    public void testDeleteEntriesNonUnique() throws SinglePointIndexException
    {
        List<IndexProto.IndexKey> keys = Arrays.asList(
                createIndexKey("key1", 1000L),
                createIndexKey("key2", 1000L)
        );

        nonUniqueIndex.putEntry(keys.get(0), 1L);
        nonUniqueIndex.putEntry(keys.get(0), 2L);
        nonUniqueIndex.putEntry(keys.get(1), 3L);
        nonUniqueIndex.putEntry(keys.get(1), 4L);

        List<Long> deletedRowIds = nonUniqueIndex.deleteEntries(keys);
        assertEquals(4, deletedRowIds.size());
        assertTrue(deletedRowIds.contains(1L));
        assertTrue(deletedRowIds.contains(2L));
        assertTrue(deletedRowIds.contains(3L));
        assertTrue(deletedRowIds.contains(4L));

        for (IndexProto.IndexKey key : keys)
        {
            assertTrue(nonUniqueIndex.getRowIds(key).isEmpty());
        }
    }

    @Test
    public void testPurgeEntries() throws SinglePointIndexException
    {
        IndexProto.IndexKey key1 = createIndexKey("key1", 1000L);
        uniqueIndex.putEntry(key1, 1L);

        IndexProto.IndexKey key1v2 = createIndexKey("key1", 2000L);
        uniqueIndex.putEntry(key1v2, 2L);

        IndexProto.IndexKey deleteKey = createIndexKey("key1", 3000L);
        uniqueIndex.deleteEntry(deleteKey);

        assertEquals(-1L, uniqueIndex.getUniqueRowId(createIndexKey("key1", 3500L)));

        List<IndexProto.IndexKey> toPurge = Arrays.asList(createIndexKey("key1", 4000L));
        List<Long> purgedRowIds = uniqueIndex.purgeEntries(toPurge);

        assertTrue(purgedRowIds.contains(1L));
        assertTrue(purgedRowIds.contains(2L));
    }
}
