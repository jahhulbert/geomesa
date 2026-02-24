/***********************************************************************
 * Copyright (c) 2013-2025 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.kafka.index

import org.junit.runner.RunWith
import org.locationtech.jts.geom.{Coordinate, Envelope}
import org.locationtech.geomesa.utils.geotools.GeometryUtils
import org.specs2.mutable.Specification
import org.specs2.runner.JUnitRunner

@RunWith(classOf[JUnitRunner])
class GeoPartitionSchemeTest extends Specification {

  val gf = GeometryUtils.geoFactory

  def point(x: Double, y: Double) = gf.createPoint(new Coordinate(x, y))

  "FixedGridPartitionScheme" should {

    "partition the world into a 4x2 grid" >> {
      val scheme = FixedGridPartitionScheme(4, 2)
      scheme.numPartitions mustEqual 8
    }

    "assign points to correct partitions in a 4x2 grid" >> {
      val scheme = FixedGridPartitionScheme(4, 2)

      // Bottom-left cell: x in [-180, -90), y in [-90, 0) => row=0, col=0 => partition 0
      scheme.partitionFor(point(-170, -80)) mustEqual 0

      // Bottom-right cell: x in [90, 180], y in [-90, 0) => row=0, col=3 => partition 3
      scheme.partitionFor(point(170, -80)) mustEqual 3

      // Top-left cell: x in [-180, -90), y in [0, 90] => row=1, col=0 => partition 4
      scheme.partitionFor(point(-170, 80)) mustEqual 4

      // Top-right cell: x in [90, 180], y in [0, 90] => row=1, col=3 => partition 7
      scheme.partitionFor(point(170, 80)) mustEqual 7
    }

    "handle boundary points" >> {
      val scheme = FixedGridPartitionScheme(4, 2)

      // Origin point
      val originPartition = scheme.partitionFor(point(0, 0))
      originPartition must be_>=(0)
      originPartition must be_<(8)

      // Exact boundary at 180
      val maxXPartition = scheme.partitionFor(point(180, 0))
      maxXPartition must be_>=(0)
      maxXPartition must be_<(8)

      // Exact boundary at 90
      val maxYPartition = scheme.partitionFor(point(0, 90))
      maxYPartition must be_>=(0)
      maxYPartition must be_<(8)

      // Exact boundary at -180, -90
      val minPartition = scheme.partitionFor(point(-180, -90))
      minPartition mustEqual 0
    }

    "find partitions for an envelope within a single cell" >> {
      val scheme = FixedGridPartitionScheme(4, 2)
      // Small bbox in bottom-left cell
      val partitions = scheme.partitionsFor(new Envelope(-170, -160, -80, -70))
      partitions must have size 1
      partitions must contain(0)
    }

    "find partitions for an envelope spanning multiple cells" >> {
      val scheme = FixedGridPartitionScheme(4, 2)
      // Bbox spanning bottom-left two columns
      val partitions = scheme.partitionsFor(new Envelope(-170, -80, -80, -70))
      partitions must have size 2
      partitions must contain(0)
      partitions must contain(1)
    }

    "find partitions for a whole-world envelope" >> {
      val scheme = FixedGridPartitionScheme(4, 2)
      val partitions = scheme.partitionsFor(new Envelope(-180, 180, -90, 90))
      partitions must have size 8
    }

    "work with a 1x1 grid (single partition)" >> {
      val scheme = FixedGridPartitionScheme(1, 1)
      scheme.numPartitions mustEqual 1
      scheme.partitionFor(point(0, 0)) mustEqual 0
      scheme.partitionFor(point(-170, 80)) mustEqual 0
    }
  }

  "GeohashPartitionScheme" should {

    "create correct number of partitions" >> {
      GeohashPartitionScheme(1).numPartitions mustEqual 32
      GeohashPartitionScheme(2).numPartitions mustEqual 1024
    }

    "assign same point to same partition consistently" >> {
      val scheme = GeohashPartitionScheme(1)
      val p = point(10, 20)
      val partition1 = scheme.partitionFor(p)
      val partition2 = scheme.partitionFor(p)
      partition1 mustEqual partition2
    }

    "assign different points to potentially different partitions" >> {
      val scheme = GeohashPartitionScheme(1)
      val p1 = point(-170, -80)
      val p2 = point(170, 80)
      // These should be in different cells
      scheme.partitionFor(p1) must not(equalTo(scheme.partitionFor(p2)))
    }

    "return valid partition IDs" >> {
      val scheme = GeohashPartitionScheme(1)
      val p = scheme.partitionFor(point(0, 0))
      p must be_>=(0)
      p must be_<(32)
    }

    "find overlapping partitions for an envelope" >> {
      val scheme = GeohashPartitionScheme(1)
      // Small envelope
      val partitions = scheme.partitionsFor(new Envelope(10, 11, 20, 21))
      partitions must not(beEmpty)
      forall(partitions) { p =>
        p must be_>=(0) and be_<(32)
      }
    }

    "return all partitions for whole-world envelope" >> {
      val scheme = GeohashPartitionScheme(1)
      val partitions = scheme.partitionsFor(new Envelope(-180, 180, -90, 90))
      partitions must have size 32
    }
  }

  "GeoPartitionScheme factory" should {

    "create grid scheme by name" >> {
      val scheme = GeoPartitionScheme("grid", Map("grid.x" -> "4", "grid.y" -> "2"))
      scheme must beAnInstanceOf[FixedGridPartitionScheme]
      scheme.numPartitions mustEqual 8
    }

    "create geohash scheme by name" >> {
      val scheme = GeoPartitionScheme("geohash", Map("geohash.prefix" -> "1"))
      scheme must beAnInstanceOf[GeohashPartitionScheme]
      scheme.numPartitions mustEqual 32
    }

    "use default grid dimensions" >> {
      val scheme = GeoPartitionScheme("grid")
      scheme.numPartitions mustEqual 8 // 4x2 default
    }
  }
}
