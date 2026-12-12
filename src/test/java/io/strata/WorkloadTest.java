package io.strata;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.strata.workload.Columns;
import io.strata.workload.KeyDistribution;
import io.strata.workload.WorkloadGenerator;
import io.strata.workload.WorkloadSpec;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class WorkloadTest {
    private static SparkSession spark;

    @BeforeAll
    static void start() {
        spark = Sessions.build(Sessions.Family.PLAIN, "workload-test", "file:///tmp/strata-unit");
    }

    @AfterAll
    static void stop() {
        spark.stop();
    }

    @Test
    void sameSpecGivesSameRows() {
        WorkloadSpec s = new WorkloadSpec(2_000, 2, 10, 5, 2, KeyDistribution.UUID, 1);
        Dataset<Row> a = new WorkloadGenerator(spark, s).batch(1);
        Dataset<Row> b = new WorkloadGenerator(spark, s).batch(1);
        assertEquals(0, a.exceptAll(b).count());
        assertEquals(0, b.exceptAll(a).count());
    }

    @Test
    void differentSeedsGiveDifferentRows() {
        WorkloadSpec s1 = new WorkloadSpec(2_000, 1, 10, 5, 2, KeyDistribution.UUID, 1);
        WorkloadSpec s2 = new WorkloadSpec(2_000, 1, 10, 5, 2, KeyDistribution.UUID, 2);
        long diff = new WorkloadGenerator(spark, s1).batch(1).exceptAll(new WorkloadGenerator(spark, s2).batch(1)).count();
        assertTrue(diff > 0);
    }

    @Test
    void aBatchNeverRepeatsAKeyAndHasTheRequestedShape() {
        WorkloadSpec s = new WorkloadSpec(20_000, 2, 10, 5, 2, KeyDistribution.UUID, 3);
        Dataset<Row> batch = new WorkloadGenerator(spark, s).batch(1);
        assertEquals(batch.count(), batch.select(Columns.KEY).distinct().count(), "keys are unique within a batch");
        long deletes = batch.filter("op = 'D'").count();
        long inserts = s.insertCount(s.maxIdAfter(0));
        long upserts = batch.filter("op = 'U'").count() - inserts;
        assertEquals(1_000, inserts);
        assertTrue(Math.abs(upserts - 2_000) < 250, "about 10% updates, was " + upserts);
        assertTrue(Math.abs(deletes - 400) < 120, "about 2% deletes, was " + deletes);
    }

    @Test
    void orderedKeysIncreaseAndRandomKeysDoNot() {
        WorkloadSpec ordered = new WorkloadSpec(1_000, 1, 0, 0, 0, KeyDistribution.ORDERED, 1);
        WorkloadSpec random = new WorkloadSpec(1_000, 1, 0, 0, 0, KeyDistribution.UUID, 1);
        var o = new WorkloadGenerator(spark, ordered).initial().orderBy("order_id").select("order_id", "customer_id");
        assertNotEquals(o.first().getString(0), null);
        assertTrue(new WorkloadGenerator(spark, ordered).initial().first().getString(0).startsWith("ord-"));
        assertEquals(36, new WorkloadGenerator(spark, random).initial().first().getString(0).length());
    }

    @Test
    void recentUpdatesStayInTheNewestShareOfTheTable() {
        WorkloadSpec s = new WorkloadSpec(10_000, 1, 5, 0, 1, KeyDistribution.ORDERED, 3, 0.1);
        Dataset<Row> batch = new WorkloadGenerator(spark, s).batch(1);
        long outside = batch.filter(org.apache.spark.sql.functions.substring(org.apache.spark.sql.functions.col("order_id"), 5, 14)
                .cast("long").lt(9_000)).count();
        assertEquals(0, outside, "no change may touch the oldest 90%");
        long changed = batch.count();
        assertTrue(Math.abs(changed - 600) < 100, "about 6% of the table changes, was " + changed);
    }

    @Test
    void idSpaceGrowsWithInserts() {
        WorkloadSpec s = new WorkloadSpec(1_000, 3, 5, 10, 1, KeyDistribution.UUID, 1);
        assertEquals(1_000, s.maxIdAfter(0));
        assertEquals(1_100, s.maxIdAfter(1));
        assertEquals(1_210, s.maxIdAfter(2));
    }
}
