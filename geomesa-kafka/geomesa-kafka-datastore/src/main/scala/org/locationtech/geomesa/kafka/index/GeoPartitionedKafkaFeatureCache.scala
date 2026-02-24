/***********************************************************************
 * Copyright (c) 2013-2025 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.kafka.index

import io.micrometer.core.instrument.{Metrics, Tags}
import org.geotools.api.feature.simple.{SimpleFeature, SimpleFeatureType}
import org.geotools.api.filter.Filter
import org.locationtech.geomesa.filter.FilterHelper
import org.locationtech.geomesa.kafka.data.KafkaDataStore
import org.locationtech.geomesa.kafka.data.KafkaDataStore.{GeoPartitionConfig, IndexConfig, LayerView}
import org.locationtech.geomesa.kafka.index.FeatureStateFactory.{FeatureExpiration, FeatureState}
import org.locationtech.geomesa.memory.cqengine.GeoCQIndex
import org.locationtech.geomesa.memory.cqengine.utils.CQIndexType
import org.locationtech.geomesa.memory.index.SimpleFeatureSpatialIndex
import org.locationtech.geomesa.memory.index.impl.{BucketIndex, SizeSeparatedBucketIndex}
import org.locationtech.geomesa.metrics.micrometer.utils.GaugeUtils
import org.locationtech.jts.geom.Geometry

import java.util.concurrent._

/**
 * Partition-aware feature cache that maintains separate spatial indices per geo-partition.
 *
 * Each instance owns a subset of partitions and only indexes features that belong to those
 * partitions. When a feature crosses a partition boundary (its geometry changes), it is
 * removed from the old partition's index and inserted into the new one.
 *
 * @param sft simple feature type
 * @param config index config
 * @param layerViews layer views
 * @param tags metrics tags
 */
class GeoPartitionedKafkaFeatureCache(
    sft: SimpleFeatureType,
    config: IndexConfig,
    layerViews: Seq[LayerView] = Seq.empty,
    tags: Tags = Tags.empty()
  ) extends KafkaFeatureCache with FeatureExpiration {

  import org.locationtech.geomesa.kafka.index.GeoPartitionedKafkaFeatureCache.{MetricsPrefix, PartitionedEntry}
  import org.locationtech.geomesa.utils.geotools.RichSimpleFeatureType.RichSimpleFeatureType

  private val geoPartition: GeoPartitionConfig = config.geoPartition.getOrElse {
    throw new IllegalArgumentException("GeoPartitionConfig is required for GeoPartitionedKafkaFeatureCache")
  }

  private val scheme: GeoPartitionScheme = geoPartition.scheme
  private val ownedPartitions: Set[Int] = {
    val owned = geoPartition.ownedPartitions
    if (owned.isEmpty) scheme.allPartitions.toSet else owned
  }

  // Global state map: feature ID -> (FeatureState, partition ID)
  private val state = GaugeUtils.mapSizeGauge(
    s"$MetricsPrefix.size", tags, new ConcurrentHashMap[String, PartitionedEntry]())

  // One spatial index per owned partition
  private val partitionIndices: Map[Int, SimpleFeatureSpatialIndex] =
    ownedPartitions.map(p => p -> createIndex(sft)).toMap

  // One feature state factory per owned partition (each bound to that partition's spatial index)
  private val partitionFactories: Map[Int, FeatureStateFactory] =
    ownedPartitions.map { p =>
      p -> FeatureStateFactory(sft, partitionIndices(p), config.expiry, this, config.executor)
    }.toMap

  override val views: Seq[KafkaFeatureCacheView] =
    layerViews.map(view => KafkaFeatureCacheView(view, createIndex(view.viewSft)))

  private val expirations = Metrics.counter(s"$MetricsPrefix.expirations", tags)

  logger.debug(s"Initialized GeoPartitionedKafkaFeatureCache with scheme $scheme, " +
    s"owned partitions: ${ownedPartitions.toSeq.sorted.mkString(",")}")

  /**
   * Put a feature into the cache with partition-aware boundary crossing detection.
   *
   * Note: this method is not thread-safe for the same feature ID (same as KafkaFeatureCacheImpl).
   * Kafka consumer partitioning ensures a given feature ID is always operated on by a single thread.
   */
  override def put(feature: SimpleFeature): Unit = {
    if (feature.getDefaultGeometry == null) {
      logger.warn(s"Null geometry detected for feature ${feature.getID}. Skipping loading into cache.")
      return
    }

    val geom = feature.getDefaultGeometry.asInstanceOf[Geometry]
    val newPartition = scheme.partitionFor(geom)
    val old = state.get(feature.getID)

    if (!ownedPartitions.contains(newPartition)) {
      // This replica doesn't own the target partition.
      // If we have an existing entry for this feature (it was previously in our territory), remove it.
      if (old != null) {
        logger.trace(s"${feature.getID} left owned partition ${old.partition}, removing")
        old.state.removeFromIndex()
        state.remove(feature.getID)
        views.foreach(_.remove(feature.getID))
      }
      return
    }

    val factory = partitionFactories(newPartition)
    val featureState = factory.createState(feature)
    logger.trace(s"${featureState.id} adding feature to partition $newPartition")

    if (old == null) {
      state.put(featureState.id, PartitionedEntry(featureState, newPartition))
      featureState.insertIntoIndex()
      views.foreach(_.put(feature))
    } else if (old.state.time <= featureState.time) {
      logger.trace(s"${featureState.id} removing old feature from partition ${old.partition}")
      old.state.removeFromIndex()
      state.put(featureState.id, PartitionedEntry(featureState, newPartition))
      featureState.insertIntoIndex()
      views.foreach { view =>
        view.remove(featureState.id)
        view.put(feature)
      }
    } else {
      logger.trace(s"${featureState.id} ignoring out of sequence feature")
      val newEntry = PartitionedEntry(featureState, newPartition)
      val oldEntry = PartitionedEntry(old.state, old.partition)
      if (!state.replace(featureState.id, newEntry, oldEntry)) {
        logger.warn(s"${featureState.id} detected inconsistent state... spatial index may be incorrect")
        old.state.removeFromIndex()
        views.foreach(_.remove(featureState.id))
      }
    }
    logger.trace(s"Current state size: ${state.size()}")
  }

  override def remove(id: String): Unit = {
    logger.trace(s"$id removing feature")
    val old = state.remove(id)
    if (old != null) {
      old.state.removeFromIndex()
      views.foreach(_.remove(id))
    }
    logger.trace(s"Current state size: ${state.size()}")
  }

  override def expire(featureState: FeatureState): Unit = {
    logger.trace(s"${featureState.id} expiring from index")
    // We need to find the entry and remove it atomically
    val entry = state.get(featureState.id)
    if (entry != null && entry.state == featureState) {
      if (state.remove(featureState.id, entry)) {
        featureState.removeFromIndex()
        views.foreach(_.remove(featureState.id))
        expirations.increment()
      }
    }
    logger.trace(s"Current state size: ${state.size()}")
  }

  override def clear(): Unit = {
    logger.trace("Clearing all partitioned indices")
    state.clear()
    partitionIndices.values.foreach(_.clear())
    views.foreach(_.clear())
  }

  override def size(): Int = state.size()

  override def size(f: Filter): Int = if (f == Filter.INCLUDE) { size() } else { query(f).length }

  override def query(id: String): Option[SimpleFeature] =
    Option(state.get(id)).flatMap(e => Option(e.state.retrieveFromIndex()))

  /**
   * Query with fan-out across relevant partitions.
   *
   * Extracts the bounding box from the filter, determines which partitions overlap,
   * and concatenates results from those partitions' spatial indices.
   */
  override def query(filter: Filter): Iterator[SimpleFeature] = {
    if (filter == Filter.INCLUDE) {
      // Query all owned partitions
      ownedPartitions.iterator.flatMap(p => partitionIndices(p).query(filter))
    } else {
      // Extract geometries from filter to determine relevant partitions
      val extracted = FilterHelper.extractGeometries(filter, sft.getGeomField, sft.isPoints)
      if (extracted.isEmpty) {
        // No spatial component - query all owned partitions
        ownedPartitions.iterator.flatMap(p => partitionIndices(p).query(filter))
      } else {
        // Determine which partitions overlap with the query bbox
        val queryPartitions = extracted.values.flatMap { geom =>
          scheme.partitionsFor(geom.getEnvelopeInternal)
        }.distinct.filter(ownedPartitions.contains)

        if (queryPartitions.isEmpty) {
          Iterator.empty
        } else {
          queryPartitions.iterator.flatMap(p => partitionIndices(p).query(filter))
        }
      }
    }
  }

  override def close(): Unit = partitionFactories.values.foreach(_.close())

  private def createIndex(sft: SimpleFeatureType): SimpleFeatureSpatialIndex = {
    if (config.cqAttributes.nonEmpty) {
      val attributes =
        if (config.cqAttributes == Seq(KafkaDataStore.CqIndexFlag)) {
          CQIndexType.getDefinedAttributes(sft) ++ Option(sft.getGeomField).map((_, CQIndexType.GEOMETRY))
        } else {
          config.cqAttributes
        }
      new GeoCQIndex(sft, attributes, config.resolution.x, config.resolution.y)
    } else if (sft.isPoints) {
      BucketIndex(sft, config.resolution.x, config.resolution.y)
    } else {
      SizeSeparatedBucketIndex(sft, config.ssiTiers, config.resolution.x / 360d, config.resolution.y / 180d)
    }
  }
}

object GeoPartitionedKafkaFeatureCache {
  private val MetricsPrefix = s"${KafkaDataStore.MetricsPrefix}.index"

  case class PartitionedEntry(state: FeatureState, partition: Int)
}
