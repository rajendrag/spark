/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.shuffle.api;

import java.util.Optional;

import org.apache.spark.annotation.Private;
import org.apache.spark.network.buffer.ManagedBuffer;
import org.apache.spark.network.shuffle.BlockFetchingListener;
import org.apache.spark.network.shuffle.DownloadFileManager;
import org.apache.spark.shuffle.api.metadata.BinaryMapOutputMetadata;

/** Executor-scoped, thread-safe retrieval of ordinary shuffle blocks from external storage. */
@Private
public interface ShuffleBlockFetcher extends AutoCloseable {
  /**
   * Return true to fetch this block through this plugin, false to use Spark's block manager.
   * Called before locality classification. Must be deterministic, thread-safe and free of I/O.
   * The metadata belongs to the same committed map attempt as the block ID.
   */
  default boolean shouldFetchBlock(
      int shuffleId,
      long mapId,
      int reduceId,
      Optional<BinaryMapOutputMetadata> metadata) {
    return true;
  }

  /**
   * Submit a request without blocking the task. Fetchers must accept both individual
   * ShuffleBlockId and ShuffleBlockBatchId strings. A batch covers consecutive partitions
   * of one map attempt selected by shouldFetchBlock, from startReduceId (inclusive) to
   * endReduceId (exclusive). Return their bytes in partition order in one buffer.
   * <p>
   * Return exactly the bytes Spark supplied to each {@link ShufflePartitionWriter}. Preserve
   * Spark's serialization, compression and I/O encryption. Reverse any additional storage
   * transformations before returning the buffer. Spark decodes the stream after retrieval.
   * <p>
   * Spark cannot diagnose corruption of externally stored blocks through the producer's
   * block manager. Report storage integrity failures through the failure callback.
   * <p>
   * Unless cancelled, report one terminal callback per ID using the original ID.
   * Success transfers a fully materialized block. Release the
   * sender's reference after the callback. The memory allowance applies to the entire request;
   * zero means disk only. Use the supplied manager for staging and delete rejected files.
   */
  ShuffleFetchHandle fetchBlocks(
      String[] blockIds,
      BlockFetchingListener listener,
      DownloadFileManager downloadFileManager,
      long maxBytesToFetchToMemory);

  /** Disk-backed result with a plugin-defined lifetime, e.g. deletion on final release. */
  abstract class DiskBuffer extends ManagedBuffer {}

  @Override
  default void close() {}
}
