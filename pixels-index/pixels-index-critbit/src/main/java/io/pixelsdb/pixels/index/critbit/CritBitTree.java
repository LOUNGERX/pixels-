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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * A thread-safe Crit-bit Tree implementation for byte array keys.
 * Crit-bit trees are compact binary tries that provide O(k) lookup, insert, and delete
 * where k is the key length in bits.
 *
 * This implementation supports:
 * - Thread-safe operations using lock-free reads and write locks
 * - Prefix-based iteration
 * - Efficient memory usage with shared key storage
 *
 * @author hank
 * @create 2025-03-24
 */
public class CritBitTree<V>
{
    private static final int KEY_LENGTH_BYTES = 8;
    private final AtomicReference<Node<V>> root = new AtomicReference<>(null);
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    private static abstract class Node<V>
    {
    }

    private static final class InternalNode<V> extends Node<V>
    {
        final int bitPosition;
        final byte[] keyBytes;
        volatile Node<V> child0;
        volatile Node<V> child1;

        InternalNode(int bitPosition, byte[] keyBytes, Node<V> child0, Node<V> child1)
        {
            this.bitPosition = bitPosition;
            this.keyBytes = keyBytes;
            this.child0 = child0;
            this.child1 = child1;
        }

        int getByteIndex()
        {
            return bitPosition / 8;
        }

        int getBitMask()
        {
            return 0x80 >>> (bitPosition % 8);
        }
    }

    private static final class LeafNode<V> extends Node<V>
    {
        final byte[] key;
        volatile V value;

        LeafNode(byte[] key, V value)
        {
            this.key = key;
            this.value = value;
        }
    }

    public CritBitTree()
    {
    }

    public boolean isEmpty()
    {
        return root.get() == null;
    }

    public V get(byte[] key)
    {
        lock.readLock().lock();
        try
        {
            LeafNode<V> leaf = findLeaf(key);
            if (leaf != null && keysEqual(key, leaf.key))
            {
                return leaf.value;
            }
            return null;
        }
        finally
        {
            lock.readLock().unlock();
        }
    }

    public V put(byte[] key, V value)
    {
        lock.writeLock().lock();
        try
        {
            LeafNode<V> newLeaf = new LeafNode<>(key.clone(), value);
            Node<V> current = root.get();

            if (current == null)
            {
                root.set(newLeaf);
                return null;
            }

            LeafNode<V> existingLeaf = findLeaf(key);
            if (existingLeaf != null && keysEqual(key, existingLeaf.key))
            {
                V oldValue = existingLeaf.value;
                existingLeaf.value = value;
                return oldValue;
            }

            byte[] existingKey = existingLeaf != null ? existingLeaf.key : null;
            int criticalBit = findCriticalBit(key, existingKey);
            root.set(insertRecursive(root.get(), newLeaf, criticalBit, key, existingLeaf));
            return null;
        }
        finally
        {
            lock.writeLock().unlock();
        }
    }

    public V remove(byte[] key)
    {
        lock.writeLock().lock();
        try
        {
            Node<V> current = root.get();
            if (current == null)
            {
                return null;
            }

            if (current instanceof LeafNode)
            {
                LeafNode<V> leaf = (LeafNode<V>) current;
                if (keysEqual(key, leaf.key))
                {
                    root.set(null);
                    return leaf.value;
                }
                return null;
            }

            RemoveResult<V> result = removeRecursive((InternalNode<V>) current, key, null, 0);
            if (result.removed)
            {
                root.set(result.newRoot);
                return result.oldValue;
            }
            return null;
        }
        finally
        {
            lock.writeLock().unlock();
        }
    }

    public List<byte[]> keysWithPrefix(byte[] prefix)
    {
        List<byte[]> result = new ArrayList<>();
        lock.readLock().lock();
        try
        {
            collectKeysWithPrefix(root.get(), prefix, result);
        }
        finally
        {
            lock.readLock().unlock();
        }
        return result;
    }

    public List<V> valuesWithPrefix(byte[] prefix)
    {
        List<V> result = new ArrayList<>();
        lock.readLock().lock();
        try
        {
            collectValuesWithPrefix(root.get(), prefix, result);
        }
        finally
        {
            lock.readLock().unlock();
        }
        return result;
    }

    public void clear()
    {
        lock.writeLock().lock();
        try
        {
            root.set(null);
        }
        finally
        {
            lock.writeLock().unlock();
        }
    }

    public int size()
    {
        lock.readLock().lock();
        try
        {
            return countNodes(root.get());
        }
        finally
        {
            lock.readLock().unlock();
        }
    }

    private LeafNode<V> findLeaf(byte[] key)
    {
        Node<V> current = root.get();
        if (current == null)
        {
            return null;
        }

        while (current instanceof InternalNode)
        {
            InternalNode<V> internal = (InternalNode<V>) current;
            int byteIndex = internal.getByteIndex();
            int direction = (byteIndex < key.length && (key[byteIndex] & internal.getBitMask()) != 0) ? 1 : 0;
            current = direction == 0 ? internal.child0 : internal.child1;
        }

        return (LeafNode<V>) current;
    }

    private int findCriticalBit(byte[] key1, byte[] key2)
    {
        if (key1 == null || key2 == null)
        {
            return 0;
        }
        int maxLen = Math.max(key1.length, key2.length);
        for (int i = 0; i < maxLen; i++)
        {
            byte b1 = i < key1.length ? key1[i] : 0;
            byte b2 = i < key2.length ? key2[i] : 0;
            if (b1 != b2)
            {
                int xor = (b1 ^ b2) & 0xFF;
                int bitPos = Integer.numberOfLeadingZeros(xor) - 24;
                return i * 8 + bitPos;
            }
        }
        return maxLen * 8;
    }

    private Node<V> insertRecursive(Node<V> node, LeafNode<V> newLeaf, int criticalBit, byte[] key, LeafNode<V> existingLeaf)
    {
        if (node instanceof LeafNode)
        {
            LeafNode<V> leaf = (LeafNode<V>) node;
            int newCriticalBit = findCriticalBit(key, leaf.key);
            int direction = getBit(key, newCriticalBit) ? 1 : 0;
            LeafNode<V> child0 = direction == 0 ? newLeaf : leaf;
            LeafNode<V> child1 = direction == 1 ? newLeaf : leaf;
            return new InternalNode<>(newCriticalBit, key, child0, child1);
        }

        InternalNode<V> internal = (InternalNode<V>) node;
        if (criticalBit < internal.bitPosition)
        {
            int direction = getBit(key, criticalBit) ? 1 : 0;
            return new InternalNode<>(criticalBit, key,
                    direction == 0 ? newLeaf : internal,
                    direction == 1 ? newLeaf : internal);
        }

        int byteIndex = internal.getByteIndex();
        int direction = (byteIndex < key.length && (key[byteIndex] & internal.getBitMask()) != 0) ? 1 : 0;
        if (direction == 0)
        {
            Node<V> newChild = insertRecursive(internal.child0, newLeaf, criticalBit, key, existingLeaf);
            return new InternalNode<>(internal.bitPosition, internal.keyBytes, newChild, internal.child1);
        }
        else
        {
            Node<V> newChild = insertRecursive(internal.child1, newLeaf, criticalBit, key, existingLeaf);
            return new InternalNode<>(internal.bitPosition, internal.keyBytes, internal.child0, newChild);
        }
    }

    private static class RemoveResult<V>
    {
        final Node<V> newRoot;
        final V oldValue;
        final boolean removed;

        RemoveResult(Node<V> newRoot, V oldValue, boolean removed)
        {
            this.newRoot = newRoot;
            this.oldValue = oldValue;
            this.removed = removed;
        }
    }

    private RemoveResult<V> removeRecursive(InternalNode<V> node, byte[] key, InternalNode<V> parent, int direction)
    {
        int byteIndex = node.getByteIndex();
        int childDir = (byteIndex < key.length && (key[byteIndex] & node.getBitMask()) != 0) ? 1 : 0;
        Node<V> child = childDir == 0 ? node.child0 : node.child1;

        if (child instanceof LeafNode)
        {
            LeafNode<V> leaf = (LeafNode<V>) child;
            if (keysEqual(key, leaf.key))
            {
                Node<V> otherChild = childDir == 0 ? node.child1 : node.child0;
                return new RemoveResult<>(otherChild, leaf.value, true);
            }
            return new RemoveResult<>(node, null, false);
        }

        RemoveResult<V> result = removeRecursive((InternalNode<V>) child, key, node, childDir);
        if (result.removed)
        {
            if (childDir == 0)
            {
                return new RemoveResult<>(
                        new InternalNode<>(node.bitPosition, node.keyBytes, result.newRoot, node.child1),
                        result.oldValue, true);
            }
            else
            {
                return new RemoveResult<>(
                        new InternalNode<>(node.bitPosition, node.keyBytes, node.child0, result.newRoot),
                        result.oldValue, true);
            }
        }
        return result;
    }

    private void collectKeysWithPrefix(Node<V> node, byte[] prefix, List<byte[]> result)
    {
        if (node == null)
        {
            return;
        }

        if (node instanceof LeafNode)
        {
            LeafNode<V> leaf = (LeafNode<V>) node;
            if (startsWith(leaf.key, prefix))
            {
                result.add(leaf.key.clone());
            }
            return;
        }

        InternalNode<V> internal = (InternalNode<V>) node;
        collectKeysWithPrefix(internal.child0, prefix, result);
        collectKeysWithPrefix(internal.child1, prefix, result);
    }

    private void collectValuesWithPrefix(Node<V> node, byte[] prefix, List<V> result)
    {
        if (node == null)
        {
            return;
        }

        if (node instanceof LeafNode)
        {
            LeafNode<V> leaf = (LeafNode<V>) node;
            if (startsWith(leaf.key, prefix))
            {
                result.add(leaf.value);
            }
            return;
        }

        InternalNode<V> internal = (InternalNode<V>) node;
        collectValuesWithPrefix(internal.child0, prefix, result);
        collectValuesWithPrefix(internal.child1, prefix, result);
    }

    private int countNodes(Node<V> node)
    {
        if (node == null)
        {
            return 0;
        }
        if (node instanceof LeafNode)
        {
            return 1;
        }
        InternalNode<V> internal = (InternalNode<V>) node;
        return countNodes(internal.child0) + countNodes(internal.child1);
    }

    private static boolean getBit(byte[] key, int bitPosition)
    {
        int byteIndex = bitPosition / 8;
        if (byteIndex >= key.length)
        {
            return false;
        }
        int bitMask = 0x80 >>> (bitPosition % 8);
        return (key[byteIndex] & bitMask) != 0;
    }

    private static boolean keysEqual(byte[] key1, byte[] key2)
    {
        if (key1.length != key2.length)
        {
            return false;
        }
        for (int i = 0; i < key1.length; i++)
        {
            if (key1[i] != key2[i])
            {
                return false;
            }
        }
        return true;
    }

    private static boolean startsWith(byte[] key, byte[] prefix)
    {
        if (prefix.length > key.length)
        {
            return false;
        }
        for (int i = 0; i < prefix.length; i++)
        {
            if (key[i] != prefix[i])
            {
                return false;
            }
        }
        return true;
    }
}
