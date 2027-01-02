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

package org.apache.spark.shuffle.sort

import java.util.Optional
import java.util.concurrent.atomic.AtomicLong

import org.apache.spark._
import org.apache.spark.network.shuffle.{BlockFetchingListener, DownloadFileManager}
import org.apache.spark.rdd.ShuffledRDD
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.serializer.{JavaSerializer, KryoSerializer}
import org.apache.spark.shuffle.BaseShuffleHandle
import org.apache.spark.shuffle.api._
import org.apache.spark.shuffle.api.metadata.{BinaryMapOutputMetadata, MapOutputCommitMessage}
import org.apache.spark.shuffle.sort.io.{LocalDiskShuffleDataIO, LocalDiskShuffleExecutorComponents}
import org.apache.spark.storage.BlockId

class ShuffleBlockFetcherSuite extends SparkFunSuite with LocalSparkContext {
  for {
    compress <- Seq(false, true)
    encrypt <- Seq(false, true)
  } {
    test(s"external reads from all sort writers (compress=$compress, encrypt=$encrypt)") {
      val conf = new SparkConf(false)
        .setMaster("local[2]")
        .setAppName("ShuffleBlockFetcherSuite")
        .set("spark.ui.enabled", "false")
        .set("spark.shuffle.manager", "sort")
        .set("spark.shuffle.sort.io.plugin.class", classOf[RoundTripShuffleDataIO].getName)
        .set("spark.shuffle.sort.bypassMergeThreshold", "2")
        .set("spark.shuffle.spill.numElementsForceSpillThreshold", "32")
        .set("spark.shuffle.compress", compress.toString)
        .set("spark.shuffle.spill.compress", compress.toString)
        .set("spark.io.compression.codec", "lz4")
        .set("spark.io.encryption.enabled", encrypt.toString)
        .set("spark.shuffle.checksum.enabled", "true")
        .set("spark.shuffle.checksum.algorithm", "CRC32")
        .set("spark.kryo.referenceTracking", "false")
      sc = new SparkContext(conf)
      val spilled = new AtomicLong()
      val fetched = new AtomicLong()
      sc.addSparkListener(new SparkListener {
        override def onTaskEnd(event: SparkListenerTaskEnd): Unit = {
          val metrics = event.taskMetrics
          if (metrics.shuffleWriteMetrics.recordsWritten > 0) {
            spilled.addAndGet(metrics.diskBytesSpilled)
          }
          fetched.addAndGet(metrics.shuffleReadMetrics.remoteBlocksFetched)
        }
      })

      val records = (0 until 512).map(i => (i, s"value-$i"))
      val input = sc.parallelize(records, 2)
      val kryo = new KryoSerializer(conf)
      val javaSerializer = new JavaSerializer(conf)
      for ((partitions, serializer, expected) <- Seq(
          (2, kryo, classOf[BypassMergeSortShuffleHandle[_, _]]),
          (4, kryo, classOf[SerializedShuffleHandle[_, _]]),
          (4, javaSerializer, classOf[BaseShuffleHandle[_, _, _]]))) {
        withClue(expected.getSimpleName) {
          val shuffled = new ShuffledRDD[Int, String, String](
            input, new HashPartitioner(partitions)).setSerializer(serializer)
          val dep = shuffled.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]]
          assert(dep.shuffleHandle.getClass == expected)
          assert(shuffled.collect().sortBy(_._1).toSeq == records)
          sc.listenerBus.waitUntilEmpty(10000)
          // All blocks went through the fetcher, even though the producer is local.
          assert(fetched.getAndSet(0) == partitions * 2)
          // Bypass writes temporary partition files directly and has no sorter to spill.
          if (partitions > 2) {
            assert(spilled.getAndSet(0) > 0)
          } else {
            assert(spilled.getAndSet(0) == 0)
          }
        }
      }
    }
  }
}

// Use real partition files and return the original bytes through the plugin callback.
// Attaching the partition count checks that each writer forwards its commit metadata.
private class RoundTripShuffleDataIO(conf: SparkConf) extends LocalDiskShuffleDataIO(conf) {
  override def executor(): ShuffleExecutorComponents =
    new LocalDiskShuffleExecutorComponents(conf) {
      override def createMapOutputWriter(
          shuffleId: Int,
          mapId: Long,
          partitions: Int): ShuffleMapOutputWriter = {
        val writer = super.createMapOutputWriter(shuffleId, mapId, partitions)
        new ShuffleMapOutputWriter {
          override def getPartitionWriter(id: Int): ShufflePartitionWriter =
            writer.getPartitionWriter(id)

          override def commitAllPartitions(checksums: Array[Long]): MapOutputCommitMessage = {
            require(checksums.length == partitions)
            val committed = writer.commitAllPartitions(checksums)
            MapOutputCommitMessage.of(committed.getPartitionLengths,
              new BinaryMapOutputMetadata(Array(partitions.toByte)))
          }

          override def abort(error: Throwable): Unit = writer.abort(error)
        }
      }

      override def createShuffleBlockFetcher(): Optional[ShuffleBlockFetcher] =
        Optional.of(new ShuffleBlockFetcher {
          override def shouldFetchBlock(
              shuffleId: Int,
              mapId: Long,
              reduceId: Int,
              metadata: Optional[BinaryMapOutputMetadata]): Boolean = {
            require(metadata.isPresent && reduceId < metadata.get().asReadOnlyBuffer().get())
            true
          }

          override def fetchBlocks(
              ids: Array[String],
              listener: BlockFetchingListener,
              files: DownloadFileManager,
              memory: Long): ShuffleFetchHandle = {
            ids.foreach { id =>
              val buffer = SparkEnv.get.blockManager.getLocalBlockData(BlockId(id))
              try {
                listener.onBlockFetchSuccess(id, buffer)
              } finally {
                buffer.release()
              }
            }
            () => ()
          }
        })
    }
}
