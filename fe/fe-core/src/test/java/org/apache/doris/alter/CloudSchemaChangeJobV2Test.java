// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.alter;

import org.apache.doris.alter.AlterJobV2.JobState;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndex.IndexState;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTable.OlapTableState;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.cloud.catalog.CloudTablet;
import org.apache.doris.catalog.TabletInvertedIndex;
import org.apache.doris.cloud.datasource.CloudInternalCatalog;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.persist.EditLog;
import org.apache.doris.qe.OriginStatement;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class CloudSchemaChangeJobV2Test {
    private static final long JOB_ID = 1001L;
    private static final long DB_ID = 2001L;
    private static final long TABLE_ID = 3001L;
    private static final long ORIGIN_IDX_ID = 100L;
    private static final long SHADOW_IDX_ID = 101L;
    private static final long PART_1 = 4001L;
    private static final long PART_2 = 4002L;

    private CloudSchemaChangeJobV2 createSchemaChangeJob() {
        CloudSchemaChangeJobV2 job = new CloudSchemaChangeJobV2("", JOB_ID, DB_ID, TABLE_ID, "tbl", 600000L);
        job.setJobState(JobState.RUNNING);
        job.addIndexSchema(SHADOW_IDX_ID, ORIGIN_IDX_ID, "__doris_shadow_tbl", 3, 4, (short) 1, null);
        for (long partId : new long[] {PART_1, PART_2}) {
            MaterializedIndex shadowIndex = new MaterializedIndex(SHADOW_IDX_ID, IndexState.SHADOW);
            for (int i = 0; i < 3; i++) {
                long originTabletId = partId * 10 + i;
                long shadowTabletId = partId * 100 + i;
                shadowIndex.addTablet(new CloudTablet(shadowTabletId), null, true);
                job.addTabletIdMap(partId, SHADOW_IDX_ID, shadowTabletId, originTabletId);
            }
            job.addPartitionShadowIndex(partId, SHADOW_IDX_ID, shadowIndex);
        }
        return job;
    }

    private CloudRollupJobV2 createRollupJob() throws Exception {
        CloudRollupJobV2 job = new CloudRollupJobV2("", JOB_ID, DB_ID, TABLE_ID, "tbl", 600000L,
                ORIGIN_IDX_ID, SHADOW_IDX_ID, "base_idx", "rollup_idx", Lists.newArrayList(),
                null, 1, 2, KeysType.DUP_KEYS, (short) 1,
                new OriginStatement("alter table tbl add rollup rollup_idx(k1)", 0), Maps.newHashMap());
        job.setJobState(JobState.RUNNING);
        for (long partId : new long[] {PART_1, PART_2}) {
            MaterializedIndex rollupIndex = new MaterializedIndex(SHADOW_IDX_ID, IndexState.SHADOW);
            for (int i = 0; i < 2; i++) {
                long baseTabletId = partId * 10 + i;
                long rollupTabletId = partId * 100 + i;
                rollupIndex.addTablet(new CloudTablet(rollupTabletId), null, true);
                job.addTabletIdMap(partId, rollupTabletId, baseTabletId);
            }
            job.addMVIndex(partId, rollupIndex);
        }
        return job;
    }

    private OlapTable mockTableWithPartitions(CloudInternalCatalog catalog, OlapTableState initialState)
            throws Exception {
        Database db = Mockito.mock(Database.class);
        OlapTable table = Mockito.mock(OlapTable.class);
        Partition p1 = Mockito.mock(Partition.class);
        Partition p2 = Mockito.mock(Partition.class);
        Mockito.when(catalog.getDbNullable(DB_ID)).thenReturn(db);
        Mockito.when(catalog.getDbOrMetaException(DB_ID)).thenReturn(db);
        Mockito.when(db.getTableNullable(TABLE_ID)).thenReturn(table);
        Mockito.when(db.getTableOrMetaException(TABLE_ID, TableType.OLAP)).thenReturn(table);
        Mockito.when(table.getId()).thenReturn(TABLE_ID);
        Mockito.when(table.getState()).thenReturn(initialState);
        Mockito.when(table.getPartition(PART_1)).thenReturn(p1);
        Mockito.when(table.getPartition(PART_2)).thenReturn(p2);
        return table;
    }

    @Test
    public void testSchemaChangeJobDoesNotPersistFormatSpecificSchemaVersions() throws Exception {
        CloudSchemaChangeJobV2 job = new CloudSchemaChangeJobV2("", 1L, 2L, 3L, "tbl", 4L);
        job.addIndexSchema(101L, 100L, "__doris_shadow_tbl", 3, 4, (short) 1, null);

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(bytes)) {
            job.write(output);
        }

        try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            CloudSchemaChangeJobV2 restored = (CloudSchemaChangeJobV2) AlterJobV2.read(input);
            Assertions.assertEquals(Long.valueOf(100L), restored.getIndexIdMap().get(101L));
        }
    }

    @Test
    public void testReplayCancelledDoesNotSendMetaServiceRpcs() throws Exception {
        CloudSchemaChangeJobV2 existingJob = createSchemaChangeJob();
        CloudSchemaChangeJobV2 replayedJob = new CloudSchemaChangeJobV2("", JOB_ID, DB_ID, TABLE_ID, "tbl", 600000L);
        replayedJob.setJobState(JobState.CANCELLED);
        replayedJob.errMsg = "user cancelled";
        replayedJob.finishedTimeMs = 123456L;

        Env env = Mockito.mock(Env.class);
        CloudInternalCatalog catalog = Mockito.mock(CloudInternalCatalog.class);
        TabletInvertedIndex invertedIndex = Mockito.mock(TabletInvertedIndex.class);
        OlapTable table = mockTableWithPartitions(catalog, OlapTableState.SCHEMA_CHANGE);

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            envMockedStatic.when(Env::getCurrentInvertedIndex).thenReturn(invertedIndex);

            existingJob.replay(replayedJob);

            Assertions.assertEquals(JobState.CANCELLED, existingJob.getJobState());
            Mockito.verify(table).setState(OlapTableState.NORMAL);
            Mockito.verify(catalog, Mockito.never())
                    .dropMaterializedIndex(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyList(), Mockito.anyBoolean());
            Mockito.verify(catalog, Mockito.never()).removeSchemaChangeJob(
                    Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(),
                    Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());
        }
    }

    @Test
    public void testRollupReplayCancelledDoesNotSendMetaServiceRpcs() throws Exception {
        CloudRollupJobV2 existingJob = createRollupJob();
        CloudRollupJobV2 replayedJob = createRollupJob();
        replayedJob.setJobState(JobState.CANCELLED);
        replayedJob.errMsg = "user cancelled";
        replayedJob.finishedTimeMs = 123456L;

        Env env = Mockito.mock(Env.class);
        CloudInternalCatalog catalog = Mockito.mock(CloudInternalCatalog.class);
        TabletInvertedIndex invertedIndex = Mockito.mock(TabletInvertedIndex.class);
        mockTableWithPartitions(catalog, OlapTableState.ROLLUP);

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            envMockedStatic.when(Env::getCurrentInvertedIndex).thenReturn(invertedIndex);

            existingJob.replay(replayedJob);

            Assertions.assertEquals(JobState.CANCELLED, existingJob.getJobState());
            Mockito.verify(catalog, Mockito.never())
                    .dropMaterializedIndex(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyList(), Mockito.anyBoolean());
            Mockito.verify(catalog, Mockito.never()).removeSchemaChangeJob(
                    Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(),
                    Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());
        }
    }

    @Test
    public void testCancelRunsMetaServiceCleanupBeforeEditLogAndPrunesMeta() throws Exception {
        CloudSchemaChangeJobV2 job = createSchemaChangeJob();

        Env env = Mockito.mock(Env.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        CloudInternalCatalog catalog = Mockito.mock(CloudInternalCatalog.class);
        TabletInvertedIndex invertedIndex = Mockito.mock(TabletInvertedIndex.class);
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        OlapTable table = mockTableWithPartitions(catalog, OlapTableState.SCHEMA_CHANGE);

        List<String> events = new CopyOnWriteArrayList<>();
        AtomicBoolean prunedAtEditLog = new AtomicBoolean(false);

        Mockito.doAnswer(inv -> {
            events.add("removeSchemaChangeJob:" + inv.getArgument(7));
            return null;
        }).when(catalog).removeSchemaChangeJob(
                Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(),
                Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());

        Mockito.doAnswer(inv -> {
            events.add("dropMaterializedIndex");
            return null;
        }).when(catalog).dropMaterializedIndex(
                Mockito.anyLong(), Mockito.anyLong(), Mockito.anyList(), Mockito.anyBoolean());

        Mockito.doAnswer(inv -> {
            events.add("setTableState:" + inv.getArgument(0));
            return null;
        }).when(table).setState(Mockito.any());

        Mockito.doAnswer(inv -> {
            events.add("logAlterJob");
            prunedAtEditLog.set(job.partitionIndexTabletMap.isEmpty() && job.partitionIndexMap.isEmpty());
            return null;
        }).when(editLog).logAlterJob(Mockito.any());

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            envMockedStatic.when(Env::getCurrentInvertedIndex).thenReturn(invertedIndex);

            Assertions.assertTrue(job.cancel("user cancelled"));
            Assertions.assertEquals(JobState.CANCELLED, job.getJobState());
            Assertions.assertTrue(prunedAtEditLog.get(),
                    "partitionIndexTabletMap and partitionIndexMap must be pruned before logAlterJob");
            Assertions.assertEquals(Long.valueOf(ORIGIN_IDX_ID), job.getIndexIdMap().get(SHADOW_IDX_ID));

            int dropIdxPos = events.indexOf("dropMaterializedIndex");
            int setNormalPos = events.indexOf("setTableState:NORMAL");
            int logPos = events.indexOf("logAlterJob");
            Assertions.assertTrue(dropIdxPos >= 6,
                    "all 6 removeSchemaChangeJob calls must complete before dropMaterializedIndex, events=" + events);
            Assertions.assertTrue(dropIdxPos < setNormalPos,
                    "dropMaterializedIndex must run before setting table state NORMAL, events=" + events);
            Assertions.assertTrue(setNormalPos < logPos,
                    "table state update must run before logAlterJob, events=" + events);
        }
    }

    @Test
    public void testRollupCancelRunsMetaServiceCleanupBeforeEditLogAndPrunesMeta() throws Exception {
        CloudRollupJobV2 job = createRollupJob();

        Env env = Mockito.mock(Env.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        CloudInternalCatalog catalog = Mockito.mock(CloudInternalCatalog.class);
        TabletInvertedIndex invertedIndex = Mockito.mock(TabletInvertedIndex.class);
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        mockTableWithPartitions(catalog, OlapTableState.ROLLUP);

        List<String> events = new CopyOnWriteArrayList<>();
        AtomicBoolean prunedAtEditLog = new AtomicBoolean(false);

        Mockito.doAnswer(inv -> {
            events.add("removeSchemaChangeJob:" + inv.getArgument(7));
            return null;
        }).when(catalog).removeSchemaChangeJob(
                Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(),
                Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());

        Mockito.doAnswer(inv -> {
            events.add("dropMaterializedIndex");
            return null;
        }).when(catalog).dropMaterializedIndex(
                Mockito.anyLong(), Mockito.anyLong(), Mockito.anyList(), Mockito.anyBoolean());

        Mockito.doAnswer(inv -> {
            events.add("logAlterJob");
            prunedAtEditLog.set(job.partitionIdToBaseRollupTabletIdMap.isEmpty()
                    && job.partitionIdToRollupIndex.isEmpty());
            return null;
        }).when(editLog).logAlterJob(Mockito.any());

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            envMockedStatic.when(Env::getCurrentInvertedIndex).thenReturn(invertedIndex);

            Assertions.assertTrue(job.cancel("user cancelled"));
            Assertions.assertEquals(JobState.CANCELLED, job.getJobState());
            Assertions.assertTrue(prunedAtEditLog.get(),
                    "rollup tablet/index maps must be pruned before logAlterJob");

            int dropIdxPos = events.indexOf("dropMaterializedIndex");
            int logPos = events.indexOf("logAlterJob");
            Assertions.assertTrue(dropIdxPos >= 4,
                    "all 4 removeSchemaChangeJob calls must complete before dropMaterializedIndex, events=" + events);
            Assertions.assertTrue(dropIdxPos < logPos,
                    "dropMaterializedIndex must run before logAlterJob, events=" + events);
        }
    }

    @Test
    public void testCancelFailureSkipsEditLogAndRetriesOnNextRun() throws Exception {
        boolean prevRunningUt = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        try {
            CloudSchemaChangeJobV2 job = createSchemaChangeJob();

            Env env = Mockito.mock(Env.class);
            EditLog editLog = Mockito.mock(EditLog.class);
            CloudInternalCatalog catalog = Mockito.mock(CloudInternalCatalog.class);
            TabletInvertedIndex invertedIndex = Mockito.mock(TabletInvertedIndex.class);
            Mockito.when(env.getEditLog()).thenReturn(editLog);
            OlapTable table = mockTableWithPartitions(catalog, OlapTableState.SCHEMA_CHANGE);

            long failingShadowTablet = PART_2 * 100 + 2;
            AtomicBoolean shouldFail = new AtomicBoolean(true);
            AtomicInteger totalRemoveCalls = new AtomicInteger(0);
            AtomicInteger failedTabletCalls = new AtomicInteger(0);

            Mockito.doAnswer(inv -> {
                totalRemoveCalls.incrementAndGet();
                long shadowTabletId = inv.getArgument(7);
                if (shadowTabletId == failingShadowTablet) {
                    failedTabletCalls.incrementAndGet();
                    if (shouldFail.get()) {
                        throw new DdlException("transient ms rpc failure");
                    }
                }
                return null;
            }).when(catalog).removeSchemaChangeJob(
                    Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(),
                    Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());

            try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
                envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
                envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
                envMockedStatic.when(Env::getCurrentInvertedIndex).thenReturn(invertedIndex);

                // First cancel attempt fails after bounded retries on the single failing tablet.
                Assertions.assertFalse(job.cancel("user cancelled"));
                Assertions.assertEquals(JobState.RUNNING, job.getJobState());
                Assertions.assertEquals(CloudSchemaChangeJobV2.MAX_CANCEL_RETRY_TIMES, failedTabletCalls.get());
                // The 5 healthy tablets ran once each, plus 3 attempts for the 1 failing tablet = 8 total.
                Assertions.assertEquals(5 + CloudSchemaChangeJobV2.MAX_CANCEL_RETRY_TIMES, totalRemoveCalls.get());
                Assertions.assertFalse(job.partitionIndexTabletMap.isEmpty());
                Mockito.verify(catalog, Mockito.never()).dropMaterializedIndex(
                        Mockito.anyLong(), Mockito.anyLong(), Mockito.anyList(), Mockito.anyBoolean());
                Mockito.verify(table, Mockito.never()).setState(OlapTableState.NORMAL);
                Mockito.verify(editLog, Mockito.never()).logAlterJob(Mockito.any());

                // Next scheduler tick retries cancelImpl via pendingCancelErrMsg instead of advancing job.
                shouldFail.set(false);
                job.run();

                Assertions.assertEquals(JobState.CANCELLED, job.getJobState());
                Assertions.assertEquals("user cancelled", job.errMsg);
                Assertions.assertTrue(job.partitionIndexTabletMap.isEmpty());
                Mockito.verify(catalog, Mockito.times(1)).dropMaterializedIndex(
                        Mockito.eq(DB_ID), Mockito.eq(TABLE_ID), Mockito.anyList(), Mockito.eq(false));
                Mockito.verify(table, Mockito.times(1)).setState(OlapTableState.NORMAL);
                Mockito.verify(editLog, Mockito.times(1)).logAlterJob(job);
            }
        } finally {
            FeConstants.runningUnitTest = prevRunningUt;
        }
    }

    @Test
    public void testDropIndexFailureSkipsEditLogAndDoesNotRepeatTabletCleanupOnRetry() throws Exception {
        boolean prevRunningUt = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        try {
            CloudSchemaChangeJobV2 job = createSchemaChangeJob();

            Env env = Mockito.mock(Env.class);
            EditLog editLog = Mockito.mock(EditLog.class);
            CloudInternalCatalog catalog = Mockito.mock(CloudInternalCatalog.class);
            TabletInvertedIndex invertedIndex = Mockito.mock(TabletInvertedIndex.class);
            Mockito.when(env.getEditLog()).thenReturn(editLog);
            OlapTable table = mockTableWithPartitions(catalog, OlapTableState.SCHEMA_CHANGE);

            AtomicBoolean failDropIndex = new AtomicBoolean(true);
            Mockito.doAnswer(inv -> {
                if (failDropIndex.get()) {
                    throw new DdlException("drop index failed");
                }
                return null;
            }).when(catalog).dropMaterializedIndex(
                    Mockito.anyLong(), Mockito.anyLong(), Mockito.anyList(), Mockito.anyBoolean());

            try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
                envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
                envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
                envMockedStatic.when(Env::getCurrentInvertedIndex).thenReturn(invertedIndex);

                Assertions.assertFalse(job.cancel("drop index error"));
                Assertions.assertEquals(JobState.RUNNING, job.getJobState());
                Mockito.verify(catalog, Mockito.times(6)).removeSchemaChangeJob(
                        Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(),
                        Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());
                Mockito.verify(catalog, Mockito.times(CloudSchemaChangeJobV2.MAX_CANCEL_RETRY_TIMES))
                        .dropMaterializedIndex(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyList(),
                                Mockito.anyBoolean());
                Mockito.verify(editLog, Mockito.never()).logAlterJob(Mockito.any());
                Mockito.verify(table, Mockito.never()).setState(OlapTableState.NORMAL);

                // Retry via run(): should skip the already-completed 6 removeSchemaChangeJob calls.
                failDropIndex.set(false);
                job.run();

                Assertions.assertEquals(JobState.CANCELLED, job.getJobState());
                Mockito.verify(catalog, Mockito.times(6)).removeSchemaChangeJob(
                        Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(),
                        Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());
                Mockito.verify(catalog, Mockito.times(CloudSchemaChangeJobV2.MAX_CANCEL_RETRY_TIMES + 1))
                        .dropMaterializedIndex(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyList(),
                                Mockito.anyBoolean());
                Mockito.verify(editLog, Mockito.times(1)).logAlterJob(job);
            }
        } finally {
            FeConstants.runningUnitTest = prevRunningUt;
        }
    }

    @Test
    public void testRollupCancelFailureSkipsEditLogAndRetriesOnNextRun() throws Exception {
        boolean prevRunningUt = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        try {
            CloudRollupJobV2 job = createRollupJob();

            Env env = Mockito.mock(Env.class);
            EditLog editLog = Mockito.mock(EditLog.class);
            CloudInternalCatalog catalog = Mockito.mock(CloudInternalCatalog.class);
            TabletInvertedIndex invertedIndex = Mockito.mock(TabletInvertedIndex.class);
            Mockito.when(env.getEditLog()).thenReturn(editLog);
            mockTableWithPartitions(catalog, OlapTableState.ROLLUP);

            AtomicBoolean shouldFail = new AtomicBoolean(true);
            Mockito.doAnswer(inv -> {
                if (shouldFail.get()) {
                    throw new DdlException("transient ms rpc failure");
                }
                return null;
            }).when(catalog).removeSchemaChangeJob(
                    Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(),
                    Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());

            try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
                envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
                envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
                envMockedStatic.when(Env::getCurrentInvertedIndex).thenReturn(invertedIndex);

                Assertions.assertFalse(job.cancel("rollup cancelled"));
                Assertions.assertEquals(JobState.RUNNING, job.getJobState());
                Assertions.assertFalse(job.partitionIdToBaseRollupTabletIdMap.isEmpty());
                Mockito.verify(catalog, Mockito.never()).dropMaterializedIndex(
                        Mockito.anyLong(), Mockito.anyLong(), Mockito.anyList(), Mockito.anyBoolean());
                Mockito.verify(editLog, Mockito.never()).logAlterJob(Mockito.any());

                shouldFail.set(false);
                job.run();

                Assertions.assertEquals(JobState.CANCELLED, job.getJobState());
                Assertions.assertEquals("rollup cancelled", job.errMsg);
                Assertions.assertTrue(job.partitionIdToBaseRollupTabletIdMap.isEmpty());
                Assertions.assertTrue(job.partitionIdToRollupIndex.isEmpty());
                Mockito.verify(catalog, Mockito.times(1)).dropMaterializedIndex(
                        Mockito.eq(DB_ID), Mockito.eq(TABLE_ID), Mockito.anyList(), Mockito.eq(false));
                Mockito.verify(editLog, Mockito.times(1)).logAlterJob(job);
            }
        } finally {
            FeConstants.runningUnitTest = prevRunningUt;
        }
    }
}
