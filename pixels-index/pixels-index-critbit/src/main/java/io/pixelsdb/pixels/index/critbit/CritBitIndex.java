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

import com.google.common.collect.ImmutableList;
import com.google.protobuf.ByteString;
import io.pixelsdb.pixels.common.exception.SinglePointIndexException;
import io.pixelsdb.pixels.common.index.SinglePointIndex;
import io.pixelsdb.pixels.index.IndexProto;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * In-memory implementation of SinglePointIndex using Crit-bit Tree.
 * This implementation provides O(k) lookup, insert, and delete operations
 * where k is the key length in bits.
 *
 * Features:
 * - Thread-safe operations
 * - MVCC support with timestamp-based versioning
 * - Efficient prefix-based lookups using crit-bit tree
 * - Support for both unique and non-unique indexes
 *
 * @author hank
 * @create 2025-03-24
 */
public class CritBitIndex implements SinglePointIndex
{
    public static final Logger LOGGER = LogManager.getLogger(CritBitIndex.class);

    private static final long TOMBSTONE_ROW_ID = Long.MAX_VALUE;

    private final long tableId;
    private final long indexId;
    private final boolean unique;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicBoolean removed = new AtomicBoolean(false);

    private final CritBitTree<VersionChain> uniqueIndex;
    private final ConcurrentHashMap<ByteString, ConcurrentHashMap<Long, VersionChain>> nonUniqueIndex;
    private final ConcurrentHashMap<ByteString, ConcurrentSkipListMap<Long, Long>> tombstones;

    public CritBitIndex(long tableId, long indexId, boolean unique)
    {
        this.tableId = tableId;
        this.indexId = indexId;
        this.unique = unique;
        this.uniqueIndex = new CritBitTree<>();
        this.nonUniqueIndex = new ConcurrentHashMap<>();
        this.tombstones = new ConcurrentHashMap<>();
    }

    @Override
    public long getTableId()
    {
        return tableId;
    }

    @Override
    public long getIndexId()
    {
        return indexId;
    }

    @Override
    public boolean isUnique()
    {
        return unique;
    }

    @Override
    public long getUniqueRowId(IndexProto.IndexKey key) throws SinglePointIndexException
    {
        checkClosed();
        if (!unique)
        {
            throw new SinglePointIndexException("getUniqueRowId can only be called on unique indexes");
        }

        byte[] compositeKey = toCompositeKey(key.getIndexId(), key.getKey());
        long snapshotTimestamp = key.getTimestamp();

        VersionChain chain = uniqueIndex.get(compositeKey);
        if (chain == null)
        {
            return -1L;
        }

        return findVisibleRowId(chain, key.getKey(), snapshotTimestamp);
    }

    @Override
    public List<Long> getRowIds(IndexProto.IndexKey key) throws SinglePointIndexException
    {
        checkClosed();
        ByteString baseKey = key.getKey();
        long snapshotTimestamp = key.getTimestamp();

        if (unique)
        {
            long rowId = getUniqueRowId(key);
            return rowId >= 0 ? ImmutableList.of(rowId) : ImmutableList.of();
        }

        ConcurrentHashMap<Long, VersionChain> rowIdMap = nonUniqueIndex.get(baseKey);
        if (rowIdMap == null || rowIdMap.isEmpty())
        {
            return ImmutableList.of();
        }

        ImmutableList.Builder<Long> builder = ImmutableList.builder();
        for (Map.Entry<Long, VersionChain> entry : rowIdMap.entrySet())
        {
            if (isVersionVisible(baseKey, entry.getValue(), snapshotTimestamp))
            {
                builder.add(entry.getKey());
            }
        }
        return builder.build();
    }

    @Override
    public boolean putEntry(IndexProto.IndexKey key, long rowId) throws SinglePointIndexException
    {
        checkClosed();
        ByteString baseKey = key.getKey();
        long timestamp = key.getTimestamp();

        if (unique)
        {
            byte[] compositeKey = toCompositeKey(key.getIndexId(), baseKey);
            VersionChain existing = uniqueIndex.get(compositeKey);
            if (existing == null)
            {
                VersionChain newChain = new VersionChain();
                newChain.addVersion(timestamp, rowId);
                uniqueIndex.put(compositeKey, newChain);
            }
            else
            {
                existing.addVersion(timestamp, rowId);
            }
        }
        else
        {
            ConcurrentHashMap<Long, VersionChain> rowIdMap =
                    nonUniqueIndex.computeIfAbsent(baseKey, k -> new ConcurrentHashMap<>());
            VersionChain chain = rowIdMap.computeIfAbsent(rowId, k -> new VersionChain());
            chain.addVersion(timestamp, rowId);
        }
        return true;
    }

    @Override
    public boolean putPrimaryEntries(List<IndexProto.PrimaryIndexEntry> entries) throws SinglePointIndexException
    {
        checkClosed();
        if (!unique)
        {
            throw new SinglePointIndexException("putPrimaryEntries can only be called on unique indexes");
        }

        for (IndexProto.PrimaryIndexEntry entry : entries)
        {
            IndexProto.IndexKey key = entry.getIndexKey();
            byte[] compositeKey = toCompositeKey(key.getIndexId(), key.getKey());
            long timestamp = key.getTimestamp();
            long rowId = entry.getRowId();

            VersionChain existing = uniqueIndex.get(compositeKey);
            if (existing == null)
            {
                VersionChain newChain = new VersionChain();
                newChain.addVersion(timestamp, rowId);
                uniqueIndex.put(compositeKey, newChain);
            }
            else
            {
                existing.addVersion(timestamp, rowId);
            }
        }
        return true;
    }

    @Override
    public boolean putSecondaryEntries(List<IndexProto.SecondaryIndexEntry> entries) throws SinglePointIndexException
    {
        checkClosed();
        for (IndexProto.SecondaryIndexEntry entry : entries)
        {
            IndexProto.IndexKey key = entry.getIndexKey();
            long rowId = entry.getRowId();
            long timestamp = key.getTimestamp();
            ByteString baseKey = key.getKey();

            if (unique)
            {
                byte[] compositeKey = toCompositeKey(key.getIndexId(), baseKey);
                VersionChain existing = uniqueIndex.get(compositeKey);
                if (existing == null)
                {
                    VersionChain newChain = new VersionChain();
                    newChain.addVersion(timestamp, rowId);
                    uniqueIndex.put(compositeKey, newChain);
                }
                else
                {
                    existing.addVersion(timestamp, rowId);
                }
            }
            else
            {
                ConcurrentHashMap<Long, VersionChain> rowIdMap =
                        nonUniqueIndex.computeIfAbsent(baseKey, k -> new ConcurrentHashMap<>());
                VersionChain chain = rowIdMap.computeIfAbsent(rowId, k -> new VersionChain());
                chain.addVersion(timestamp, rowId);
            }
        }
        return true;
    }

    @Override
    public long updatePrimaryEntry(IndexProto.IndexKey key, long rowId) throws SinglePointIndexException
    {
        checkClosed();
        if (!unique)
        {
            throw new SinglePointIndexException("updatePrimaryEntry can only be called on unique indexes");
        }

        long prevRowId = getUniqueRowId(key);
        putEntry(key, rowId);
        return prevRowId;
    }

    @Override
    public List<Long> updateSecondaryEntry(IndexProto.IndexKey key, long rowId) throws SinglePointIndexException
    {
        checkClosed();
        if (unique)
        {
            long prevRowId = getUniqueRowId(key);
            putEntry(key, rowId);
            return prevRowId >= 0 ? ImmutableList.of(prevRowId) : ImmutableList.of();
        }
        else
        {
            List<Long> prevRowIds = getRowIds(key);
            putEntry(key, rowId);
            return prevRowIds;
        }
    }

    @Override
    public List<Long> updatePrimaryEntries(List<IndexProto.PrimaryIndexEntry> entries) throws SinglePointIndexException
    {
        checkClosed();
        if (!unique)
        {
            throw new SinglePointIndexException("updatePrimaryEntries can only be called on unique indexes");
        }

        ImmutableList.Builder<Long> builder = ImmutableList.builder();
        for (IndexProto.PrimaryIndexEntry entry : entries)
        {
            long prevRowId = getUniqueRowId(entry.getIndexKey());
            if (prevRowId >= 0)
            {
                builder.add(prevRowId);
            }
            putEntry(entry.getIndexKey(), entry.getRowId());
        }
        return builder.build();
    }

    @Override
    public List<Long> updateSecondaryEntries(List<IndexProto.SecondaryIndexEntry> entries) throws SinglePointIndexException
    {
        checkClosed();
        ImmutableList.Builder<Long> builder = ImmutableList.builder();
        for (IndexProto.SecondaryIndexEntry entry : entries)
        {
            IndexProto.IndexKey key = entry.getIndexKey();
            long rowId = entry.getRowId();

            if (unique)
            {
                long prevRowId = getUniqueRowId(key);
                if (prevRowId >= 0)
                {
                    builder.add(prevRowId);
                }
            }
            else
            {
                builder.addAll(getRowIds(key));
            }
            putEntry(key, rowId);
        }
        return builder.build();
    }

    @Override
    public long deleteUniqueEntry(IndexProto.IndexKey key) throws SinglePointIndexException
    {
        checkClosed();
        if (!unique)
        {
            throw new SinglePointIndexException("deleteUniqueEntry can only be called on unique indexes");
        }

        long rowId = getUniqueRowId(key);
        if (rowId < 0)
        {
            return -1L;
        }

        addTombstone(key.getKey(), key.getTimestamp());
        return rowId;
    }

    @Override
    public List<Long> deleteEntry(IndexProto.IndexKey key) throws SinglePointIndexException
    {
        checkClosed();
        if (unique)
        {
            long rowId = getUniqueRowId(key);
            if (rowId < 0)
            {
                return ImmutableList.of();
            }
            addTombstone(key.getKey(), key.getTimestamp());
            return ImmutableList.of(rowId);
        }
        else
        {
            List<Long> rowIds = getRowIds(key);
            if (rowIds.isEmpty())
            {
                return ImmutableList.of();
            }
            addTombstone(key.getKey(), key.getTimestamp());
            return rowIds;
        }
    }

    @Override
    public List<Long> deleteEntries(List<IndexProto.IndexKey> keys) throws SinglePointIndexException
    {
        checkClosed();
        ImmutableList.Builder<Long> builder = ImmutableList.builder();
        for (IndexProto.IndexKey key : keys)
        {
            builder.addAll(deleteEntry(key));
        }
        return builder.build();
    }

    @Override
    public List<Long> purgeEntries(List<IndexProto.IndexKey> indexKeys) throws SinglePointIndexException
    {
        checkClosed();
        ImmutableList.Builder<Long> builder = ImmutableList.builder();

        for (IndexProto.IndexKey key : indexKeys)
        {
            ByteString baseKey = key.getKey();
            ConcurrentSkipListMap<Long, Long> existingTombstones = tombstones.get(baseKey);
            if (existingTombstones == null)
            {
                continue;
            }

            Long tombstone = existingTombstones.floorKey(key.getTimestamp());
            if (tombstone != null)
            {
                if (unique)
                {
                    byte[] compositeKey = toCompositeKey(key.getIndexId(), baseKey);
                    VersionChain chain = uniqueIndex.get(compositeKey);
                    if (chain != null)
                    {
                        List<Long> purged = chain.purgeVersionsUpTo(tombstone);
                        builder.addAll(purged);
                        if (chain.isEmpty())
                        {
                            uniqueIndex.remove(compositeKey);
                        }
                    }
                }
                else
                {
                    ConcurrentHashMap<Long, VersionChain> rowIdMap = nonUniqueIndex.get(baseKey);
                    if (rowIdMap != null)
                    {
                        List<Long> toRemove = new ArrayList<>();
                        for (Map.Entry<Long, VersionChain> entry : rowIdMap.entrySet())
                        {
                            List<Long> purged = entry.getValue().purgeVersionsUpTo(tombstone);
                            builder.addAll(purged);
                            if (entry.getValue().isEmpty())
                            {
                                toRemove.add(entry.getKey());
                            }
                        }
                        for (Long rowId : toRemove)
                        {
                            rowIdMap.remove(rowId);
                        }
                        if (rowIdMap.isEmpty())
                        {
                            nonUniqueIndex.remove(baseKey);
                        }
                    }
                }

                existingTombstones.headMap(tombstone, true).clear();
                if (existingTombstones.isEmpty())
                {
                    tombstones.remove(baseKey);
                }
            }
        }
        return builder.build();
    }

    @Override
    @Deprecated
    public void close() throws IOException
    {
        if (closed.compareAndSet(false, true))
        {
            LOGGER.debug("CritBitIndex closed for table {} index {}", tableId, indexId);
        }
    }

    @Override
    public boolean closeAndRemove() throws SinglePointIndexException
    {
        if (closed.compareAndSet(false, true) && removed.compareAndSet(false, true))
        {
            uniqueIndex.clear();
            nonUniqueIndex.clear();
            tombstones.clear();
            LOGGER.debug("CritBitIndex closed and removed for table {} index {}", tableId, indexId);
            return true;
        }
        return false;
    }

    public int size()
    {
        return uniqueIndex.size();
    }

    private void checkClosed() throws SinglePointIndexException
    {
        if (closed.get())
        {
            throw new SinglePointIndexException("CritBitIndex is closed for table " + tableId + " index " + indexId);
        }
    }

    private byte[] toCompositeKey(long indexId, ByteString key)
    {
        int keySize = key.size();
        byte[] compositeKey = new byte[Long.BYTES + keySize];
        ByteBuffer buffer = ByteBuffer.wrap(compositeKey);
        buffer.putLong(indexId);
        key.copyTo(buffer);
        return compositeKey;
    }

    private void addTombstone(ByteString baseKey, long timestamp)
    {
        ConcurrentSkipListMap<Long, Long> existingTombstones =
                tombstones.computeIfAbsent(baseKey, k -> new ConcurrentSkipListMap<>());
        existingTombstones.put(timestamp, TOMBSTONE_ROW_ID);
    }

    private long findVisibleRowId(VersionChain chain, ByteString baseKey, long snapshotTimestamp)
    {
        Long visibleTimestamp = chain.floorTimestamp(snapshotTimestamp);
        if (visibleTimestamp == null)
        {
            return -1L;
        }

        if (!isVersionVisible(baseKey, visibleTimestamp, snapshotTimestamp))
        {
            return -1L;
        }

        return chain.getRowId(visibleTimestamp);
    }

    private boolean isVersionVisible(ByteString baseKey, VersionChain chain, long snapshotTimestamp)
    {
        Long visibleTimestamp = chain.floorTimestamp(snapshotTimestamp);
        if (visibleTimestamp == null)
        {
            return false;
        }
        return isVersionVisible(baseKey, visibleTimestamp, snapshotTimestamp);
    }

    private boolean isVersionVisible(ByteString baseKey, long versionTimestamp, long snapshotTimestamp)
    {
        ConcurrentSkipListMap<Long, Long> existingTombstones = tombstones.get(baseKey);
        if (existingTombstones == null)
        {
            return true;
        }

        Long tombstoneTimestamp = existingTombstones.ceilingKey(versionTimestamp);
        return tombstoneTimestamp == null || tombstoneTimestamp > snapshotTimestamp;
    }

    private static class VersionChain
    {
        private final ConcurrentSkipListMap<Long, Long> versions = new ConcurrentSkipListMap<>();

        void addVersion(long timestamp, long rowId)
        {
            versions.put(timestamp, rowId);
        }

        Long floorTimestamp(long timestamp)
        {
            return versions.floorKey(timestamp);
        }

        long getRowId(long timestamp)
        {
            Long rowId = versions.get(timestamp);
            return rowId != null ? rowId : -1L;
        }

        List<Long> purgeVersionsUpTo(long timestamp)
        {
            ImmutableList.Builder<Long> builder = ImmutableList.builder();
            NavigableMap<Long, Long> toPurge = versions.headMap(timestamp, true);
            builder.addAll(toPurge.values());
            toPurge.clear();
            return builder.build();
        }

        boolean isEmpty()
        {
            return versions.isEmpty();
        }
    }
}
