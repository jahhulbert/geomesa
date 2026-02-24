/***********************************************************************
 * Copyright (c) 2013-2025 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.kafka.index

import org.locationtech.jts.geom.{Envelope, Geometry, Point}

/**
 * Trait for partitioning the world geographically into numbered partitions
 */
trait GeoPartitionScheme {

  /**
   * Total number of partitions
   */
  def numPartitions: Int

  /**
   * Determine which partition a geometry belongs to, based on its centroid or representative point
   *
   * @param geom geometry
   * @return partition number
   */
  def partitionFor(geom: Geometry): Int

  /**
   * Determine which partitions overlap with the given envelope (bounding box)
   *
   * @param envelope bounding box
   * @return sequence of partition numbers that overlap
   */
  def partitionsFor(envelope: Envelope): Seq[Int]

  /**
   * All partition numbers
   */
  def allPartitions: Seq[Int] = 0 until numPartitions
}

object GeoPartitionScheme {

  /**
   * Create a partition scheme by name
   *
   * @param scheme scheme name: "grid", "geohash", or a fully-qualified class name
   * @param options scheme options
   * @return
   */
  def apply(scheme: String, options: Map[String, String] = Map.empty): GeoPartitionScheme = {
    scheme.toLowerCase match {
      case "grid" =>
        val x = options.getOrElse("grid.x", "4").toInt
        val y = options.getOrElse("grid.y", "2").toInt
        FixedGridPartitionScheme(x, y)
      case "geohash" =>
        val prefix = options.getOrElse("geohash.prefix", "3").toInt
        GeohashPartitionScheme(prefix)
      case fqcn =>
        val clazz = Class.forName(fqcn)
        clazz.getDeclaredConstructor().newInstance().asInstanceOf[GeoPartitionScheme]
    }
  }
}

/**
 * Divides [-180,180] x [-90,90] into a regular grid of cells
 *
 * @param xDivisions number of columns
 * @param yDivisions number of rows
 */
case class FixedGridPartitionScheme(xDivisions: Int, yDivisions: Int) extends GeoPartitionScheme {

  require(xDivisions > 0 && yDivisions > 0, "Grid dimensions must be positive")

  override val numPartitions: Int = xDivisions * yDivisions

  private val dx = 360.0 / xDivisions
  private val dy = 180.0 / yDivisions

  override def partitionFor(geom: Geometry): Int = {
    val coord = geom match {
      case p: Point => p.getCoordinate
      case _        => geom.getCentroid.getCoordinate
    }
    val col = math.min(math.floor((coord.x + 180.0) / dx).toInt, xDivisions - 1).max(0)
    val row = math.min(math.floor((coord.y + 90.0) / dy).toInt, yDivisions - 1).max(0)
    row * xDivisions + col
  }

  override def partitionsFor(envelope: Envelope): Seq[Int] = {
    val minCol = math.min(math.floor((envelope.getMinX + 180.0) / dx).toInt, xDivisions - 1).max(0)
    val maxCol = math.min(math.floor((envelope.getMaxX + 180.0) / dx).toInt, xDivisions - 1).max(0)
    val minRow = math.min(math.floor((envelope.getMinY + 90.0) / dy).toInt, yDivisions - 1).max(0)
    val maxRow = math.min(math.floor((envelope.getMaxY + 90.0) / dy).toInt, yDivisions - 1).max(0)
    for {
      row <- minRow to maxRow
      col <- minCol to maxCol
    } yield {
      row * xDivisions + col
    }
  }

  override def toString: String = s"FixedGridPartitionScheme(${xDivisions}x${yDivisions})"
}

/**
 * Partitions based on geohash prefix. Maps each geohash prefix to a partition ID.
 *
 * Geohash uses a base-32 encoding. A prefix of length 1 yields 32 partitions,
 * length 2 yields 1024, etc.
 *
 * @param prefixLength geohash prefix length
 */
case class GeohashPartitionScheme(prefixLength: Int) extends GeoPartitionScheme {

  require(prefixLength > 0 && prefixLength <= 4, "Geohash prefix length must be between 1 and 4")

  override val numPartitions: Int = math.pow(32, prefixLength).toInt

  override def partitionFor(geom: Geometry): Int = {
    val coord = geom match {
      case p: Point => p.getCoordinate
      case _        => geom.getCentroid.getCoordinate
    }
    encodeToIndex(coord.y, coord.x, prefixLength)
  }

  override def partitionsFor(envelope: Envelope): Seq[Int] = {
    // For small envelopes, compute corner partitions and return range
    // For large envelopes, check all partitions for overlap
    val corners = Seq(
      encodeToIndex(envelope.getMinY, envelope.getMinX, prefixLength),
      encodeToIndex(envelope.getMinY, envelope.getMaxX, prefixLength),
      encodeToIndex(envelope.getMaxY, envelope.getMinX, prefixLength),
      encodeToIndex(envelope.getMaxY, envelope.getMaxX, prefixLength)
    ).distinct

    if (corners.size == 1) {
      corners
    } else {
      // Brute-force: check all partitions for overlap with the envelope
      // This is acceptable because numPartitions is bounded (max 32^4 = ~1M, but typically 32 or 1024)
      allPartitions.filter { p =>
        val cellEnv = envelopeForPartition(p)
        envelope.intersects(cellEnv)
      }
    }
  }

  /**
   * Compute the envelope for a given partition (geohash cell)
   */
  private def envelopeForPartition(partition: Int): Envelope = {
    var minLat = -90.0
    var maxLat = 90.0
    var minLon = -180.0
    var maxLon = 180.0
    var isLon = true

    var remaining = partition
    var i = prefixLength - 1
    while (i >= 0) {
      val charIndex = (remaining / math.pow(32, i).toInt) % 32
      remaining = remaining % math.pow(32, i).toInt
      var bit = 4
      while (bit >= 0) {
        if (isLon) {
          val mid = (minLon + maxLon) / 2
          if ((charIndex & (1 << bit)) != 0) minLon = mid else maxLon = mid
        } else {
          val mid = (minLat + maxLat) / 2
          if ((charIndex & (1 << bit)) != 0) minLat = mid else maxLat = mid
        }
        isLon = !isLon
        bit -= 1
      }
      i -= 1
    }
    new Envelope(minLon, maxLon, minLat, maxLat)
  }

  /**
   * Encode lat/lon to a geohash integer index (partition number)
   */
  private def encodeToIndex(lat: Double, lon: Double, precision: Int): Int = {
    var minLat = -90.0
    var maxLat = 90.0
    var minLon = -180.0
    var maxLon = 180.0
    var isLon = true
    var result = 0

    var i = 0
    while (i < precision) {
      var charIndex = 0
      var bit = 4
      while (bit >= 0) {
        if (isLon) {
          val mid = (minLon + maxLon) / 2
          if (lon >= mid) { charIndex |= (1 << bit); minLon = mid } else { maxLon = mid }
        } else {
          val mid = (minLat + maxLat) / 2
          if (lat >= mid) { charIndex |= (1 << bit); minLat = mid } else { maxLat = mid }
        }
        isLon = !isLon
        bit -= 1
      }
      result = result * 32 + charIndex
      i += 1
    }
    // Clamp to valid range
    math.min(result, numPartitions - 1).max(0)
  }

  override def toString: String = s"GeohashPartitionScheme(prefix=$prefixLength)"
}
