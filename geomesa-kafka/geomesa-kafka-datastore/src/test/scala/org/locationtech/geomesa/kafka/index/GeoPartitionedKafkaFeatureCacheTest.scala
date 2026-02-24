/***********************************************************************
 * Copyright (c) 2013-2025 General Atomics Integrated Intelligence, Inc.
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Apache License, Version 2.0
 * which accompanies this distribution and is available at
 * https://www.apache.org/licenses/LICENSE-2.0
 ***********************************************************************/

package org.locationtech.geomesa.kafka.index

import io.micrometer.core.instrument.Tags
import org.geotools.api.feature.simple.SimpleFeature
import org.geotools.filter.text.ecql.ECQL
import org.junit.runner.RunWith
import org.locationtech.geomesa.features.ScalaSimpleFeature
import org.locationtech.geomesa.kafka.data.KafkaDataStore.{GeoPartitionConfig, IndexConfig, IndexResolution, NeverExpireConfig}
import org.locationtech.geomesa.metrics.micrometer.utils.TagUtils
import org.locationtech.geomesa.utils.geotools.SimpleFeatureTypes
import org.specs2.mutable.Specification
import org.specs2.runner.JUnitRunner

@RunWith(classOf[JUnitRunner])
class GeoPartitionedKafkaFeatureCacheTest extends Specification {

  sequential

  val wholeWorldFilter = ECQL.toFilter("INTERSECTS(geom, POLYGON((-180 -90, -180 90, 0 90, 180 90, 180 -90, 0 -90, -180 -90)))")

  val sft = SimpleFeatureTypes.createType("track", "trackId:String,*geom:Point:srid=4326")

  val res = IndexResolution(360, 180)

  // 4x2 grid: partition 0 = [-180,-90)x[-90,0), partition 4 = [-180,-90)x[0,90]
  // partition 2 = [0,90)x[-90,0), partition 6 = [0,90)x[0,90]
  val scheme = FixedGridPartitionScheme(4, 2)

  private val tags = Tags.of("store", "test", "catalog", "test").and(TagUtils.typeNameTag("test"))

  def track(id: String, wkt: String): SimpleFeature = ScalaSimpleFeature.create(sft, id, id, wkt)

  def cache(ownedPartitions: Set[Int] = Set.empty): GeoPartitionedKafkaFeatureCache = {
    val geoPartition = GeoPartitionConfig(scheme, ownedPartitions)
    val config = IndexConfig(NeverExpireConfig, res, Seq.empty, Seq.empty, lazyDeserialization = true, None, Some(geoPartition))
    new GeoPartitionedKafkaFeatureCache(sft, config, tags = tags)
  }

  "GeoPartitionedKafkaFeatureCache" should {

    "put and query within a single partition" >> {
      val c = cache()
      try {
        val f = track("t1", "POINT (30 30)")
        c.put(f)
        c.query(f.getID) must beSome(f)
        c.size() mustEqual 1
      } finally {
        c.close()
      }
    }

    "put features in different partitions" >> {
      val c = cache()
      try {
        val f1 = track("t1", "POINT (-170 -80)") // partition 0
        val f2 = track("t2", "POINT (170 80)")    // partition 7
        c.put(f1)
        c.put(f2)
        c.query(f1.getID) must beSome(f1)
        c.query(f2.getID) must beSome(f2)
        c.size() mustEqual 2
      } finally {
        c.close()
      }
    }

    "handle boundary crossing - feature moves between partitions" >> {
      val c = cache()
      try {
        // Feature starts in partition covering (30,30) area
        val v0 = track("t1", "POINT (30 30)")
        c.put(v0)
        c.query("t1") must beSome(v0)
        c.size() mustEqual 1

        // Feature moves to a very different location (different partition)
        val v1 = track("t1", "POINT (-170 -80)")
        c.put(v1)
        c.query("t1") must beSome(v1)
        c.size() mustEqual 1

        // Should be queryable at new location, not old
        val queryNearNew = ECQL.toFilter("INTERSECTS(geom, POLYGON((-180 -90, -180 -70, -160 -70, -160 -90, -180 -90)))")
        c.query(queryNearNew).toSeq must contain(v1)

        val queryNearOld = ECQL.toFilter("INTERSECTS(geom, POLYGON((20 20, 20 40, 40 40, 40 20, 20 20)))")
        c.query(queryNearOld).toSeq must not(contain(v0))
      } finally {
        c.close()
      }
    }

    "remove features" >> {
      val c = cache()
      try {
        val f = track("t1", "POINT (30 30)")
        c.put(f)
        c.size() mustEqual 1
        c.remove("t1")
        c.query("t1") must beNone
        c.size() mustEqual 0
      } finally {
        c.close()
      }
    }

    "clear all features" >> {
      val c = cache()
      try {
        c.put(track("t1", "POINT (-170 -80)"))
        c.put(track("t2", "POINT (170 80)"))
        c.put(track("t3", "POINT (0 0)"))
        c.size() mustEqual 3
        c.clear()
        c.size() mustEqual 0
        c.query(wholeWorldFilter).toSeq must beEmpty
      } finally {
        c.close()
      }
    }

    "fan-out query across multiple partitions" >> {
      val c = cache()
      try {
        val f1 = track("t1", "POINT (-170 -80)") // partition 0
        val f2 = track("t2", "POINT (170 80)")    // partition 7
        val f3 = track("t3", "POINT (30 30)")     // some middle partition
        c.put(f1)
        c.put(f2)
        c.put(f3)

        val all = c.query(wholeWorldFilter).toSeq
        all must have size 3
        all must containTheSameElementsAs(Seq(f1, f2, f3))
      } finally {
        c.close()
      }
    }

    "filter by owned partitions - skip features outside owned set" >> {
      // Only own partition 0 (bottom-left: x in [-180,-90), y in [-90,0))
      val c = cache(ownedPartitions = Set(0))
      try {
        val inRange = track("t1", "POINT (-170 -80)")   // partition 0
        val outRange = track("t2", "POINT (170 80)")     // partition 7

        c.put(inRange)
        c.put(outRange) // should be skipped

        c.query("t1") must beSome(inRange)
        c.query("t2") must beNone
        c.size() mustEqual 1
      } finally {
        c.close()
      }
    }

    "handle feature leaving owned partition" >> {
      // Own partition 0 and partition 6
      val partition0 = 0  // [-180,-90) x [-90,0)
      val partition6 = 6  // [0,90) x [0,90]
      val c = cache(ownedPartitions = Set(partition0, partition6))
      try {
        // Feature starts in partition 0
        val v0 = track("t1", "POINT (-170 -80)")
        c.put(v0)
        c.query("t1") must beSome(v0)
        c.size() mustEqual 1

        // Feature moves to partition 7 (NOT owned)
        val v1 = track("t1", "POINT (170 80)")
        c.put(v1) // should remove from partition 0 since feature left our territory
        c.query("t1") must beNone
        c.size() mustEqual 0
      } finally {
        c.close()
      }
    }

    "query with null geometry skipped" >> {
      val c = cache()
      try {
        val f1 = track("t1", "POINT (30 30)")
        val f2 = track("t2", "POINT (null null)")
        c.put(f1)
        c.put(f2) // should be skipped due to null geometry
        c.size() mustEqual 1
        c.query(wholeWorldFilter).toSeq mustEqual Seq(f1)
      } finally {
        c.close()
      }
    }

    "size accuracy after migrations" >> {
      val c = cache()
      try {
        c.put(track("t1", "POINT (-170 -80)"))
        c.put(track("t2", "POINT (170 80)"))
        c.size() mustEqual 2

        // Move t1 to a different partition
        c.put(track("t1", "POINT (170 80)"))
        c.size() mustEqual 2

        // Remove one
        c.remove("t2")
        c.size() mustEqual 1

        // Move the remaining one again
        c.put(track("t1", "POINT (-170 -80)"))
        c.size() mustEqual 1
      } finally {
        c.close()
      }
    }
  }
}
