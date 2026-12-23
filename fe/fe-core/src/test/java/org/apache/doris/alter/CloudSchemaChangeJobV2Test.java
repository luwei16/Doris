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

import org.apache.doris.binlog.AlterJobRecord;
import org.apache.doris.binlog.BinlogManager;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.cloud.datasource.CloudInternalCatalog;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.OperationType;
import org.apache.doris.persist.ReplaceTableOperationLog;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.ArrayList;
import java.util.List;

public class CloudSchemaChangeJobV2Test {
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

    private static CloudSchemaChangeJobV2 restore(AlterJobV2 job) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        job.write(new DataOutputStream(bytes));
        return (CloudSchemaChangeJobV2) AlterJobV2.read(new DataInputStream(
                new ByteArrayInputStream(bytes.toByteArray())));
    }

    private static CloudSchemaChangeJobV2 runningJob() {
        CloudSchemaChangeJobV2 job = new CloudSchemaChangeJobV2("", 1L, 2L, 3L, "tbl", 4L);
        job.addIndexSchema(101L, 100L, "__doris_shadow_tbl", 3, 4, (short) 1, null);
        job.addTabletIdMap(5L, 101L, 7L, 6L);
        job.setJobState(AlterJobV2.JobState.RUNNING);
        return job;
    }

    private static class Fixture implements AutoCloseable {
        final boolean oldConfig = Config.enable_cloud_schema_change_master_only_cleanup;
        final boolean oldUnitTest = FeConstants.runningUnitTest;
        final CloudInternalCatalog catalog = Mockito.mock(CloudInternalCatalog.class);
        final Env env = Mockito.mock(Env.class);
        final OlapTable table = Mockito.mock(OlapTable.class);
        final EditLog editLog = Mockito.mock(EditLog.class);
        final List<CloudSchemaChangeJobV2> records = new ArrayList<>();
        final MockedStatic<Env> mocked = Mockito.mockStatic(Env.class);

        Fixture() throws Exception {
            mocked.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            mocked.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.isMaster()).thenReturn(true);
            Mockito.when(env.getEditLog()).thenReturn(editLog);
            Database db = Mockito.mock(Database.class);
            Mockito.when(catalog.getDbOrMetaException(2L)).thenReturn(db);
            Mockito.when(catalog.getDbNullable(2L)).thenReturn(db);
            Mockito.when(db.getTableNullable(3L)).thenReturn(table);
            Mockito.when(db.getTableOrMetaException(3L, TableIf.TableType.OLAP)).thenReturn(table);
            Mockito.when(table.getState()).thenReturn(OlapTable.OlapTableState.SCHEMA_CHANGE);
            Mockito.when(catalog.removeSchemaChangeJob(1L, 2L, 3L, 100L, 101L, 5L, 6L, 7L)).thenReturn(true);
            Mockito.doAnswer(invocation -> {
                records.add(restore(invocation.getArgument(0)));
                return null;
            }).when(editLog).logAlterJob(Mockito.any());
            Config.enable_cloud_schema_change_master_only_cleanup = true;
            FeConstants.runningUnitTest = true;
        }

        @Override
        public void close() {
            Config.enable_cloud_schema_change_master_only_cleanup = oldConfig;
            FeConstants.runningUnitTest = oldUnitTest;
            mocked.close();
        }
    }

    @Test
    public void testCancelledReplaySkipsRemoteCleanup() throws Exception {
        try (Fixture f = new Fixture()) {
            CloudSchemaChangeJobV2 job = runningJob();
            CloudSchemaChangeJobV2 follower = restore(job);
            Assertions.assertTrue(job.cancel("test"));
            Mockito.verify(f.catalog).removeSchemaChangeJob(1L, 2L, 3L, 100L, 101L, 5L, 6L, 7L);
            Mockito.clearInvocations(f.catalog, f.table);
            Mockito.when(f.env.isMaster()).thenReturn(false);
            f.records.forEach(follower::replay);
            Mockito.verify(f.table).deleteIndexInfo("__doris_shadow_tbl");
            Mockito.verify(f.table).setState(OlapTable.OlapTableState.NORMAL);
            Assertions.assertEquals(AlterJobV2.JobState.CANCELLED, follower.getJobState());
            Mockito.verify(f.catalog, Mockito.never()).removeSchemaChangeJob(1L, 2L, 3L, 100L, 101L, 5L, 6L, 7L);
            Mockito.verify(f.catalog, Mockito.never()).dropMaterializedIndex(2L, 3L, List.of(101L), false);
            Assertions.assertEquals(2, f.records.size());
            Assertions.assertTrue(f.records.get(0).isCancelCleanupPending());
            Assertions.assertTrue(f.records.get(1).isCancelCleanupDone());
            Assertions.assertTrue(f.records.get(1).indexIdMap.isEmpty());
            Assertions.assertTrue(f.records.get(1).partitionIndexTabletMap.isEmpty());
            Assertions.assertTrue(job.partitionIndexTabletMap.isEmpty());
            Assertions.assertTrue(follower.partitionIndexTabletMap.isEmpty());
            Assertions.assertEquals(job.finishedTimeMs, follower.finishedTimeMs);
            Assertions.assertEquals("test", follower.errMsg);
        }
    }

    @Test
    public void testCancelBeforeSubmittingTasks() throws Exception {
        try (Fixture f = new Fixture()) {
            CloudSchemaChangeJobV2 job = runningJob();
            job.setJobState(AlterJobV2.JobState.PENDING);
            job.cancel("before submit");
            Assertions.assertTrue(f.records.get(0).partitionIndexTabletMap.isEmpty());
            Assertions.assertTrue(job.isCancelCleanupDone());
            Mockito.verify(f.catalog, Mockito.never()).removeSchemaChangeJob(1L, 2L, 3L, 100L, 101L, 5L, 6L, 7L);
            Mockito.verify(f.catalog).dropMaterializedIndex(2L, 3L, List.of(101L), false);
        }
    }

    @Test
    public void testLargeCancelDoesNotBlockReplaceTableReplay() throws Exception {
        try (Fixture f = new Fixture()) {
            CloudSchemaChangeJobV2 job = runningJob();
            Mockito.when(f.env.isMaster()).thenReturn(false);
            job.cancel("cancelled");
            Assertions.assertEquals(1, f.records.size());
            CloudSchemaChangeJobV2 pending = f.records.get(0);
            pending.finishedTimeMs = 1;
            for (long i = 1; i < 4176L * 8; i++) {
                pending.addTabletIdMap(5L, 101L, 7L + i * 2, 6L + i * 2);
            }
            // MTMV replacement uses OP_REPLACE_TABLE. The next entry must reach its handler
            // even when the master has not acknowledged cleanup yet.
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                JournalEntity entry = new JournalEntity();
                entry.setOpCode(OperationType.OP_ALTER_JOB_V2);
                entry.setData(pending);
                entry.write(out);
                entry.setOpCode(OperationType.OP_REPLACE_TABLE);
                entry.setData(new ReplaceTableOperationLog(2, 10, "mv", 11, "new_mv", false, true));
                entry.write(out);
            }
            SchemaChangeHandler follower = new SchemaChangeHandler();
            follower.addAlterJobV2(runningJob());
            Alter alter = Mockito.mock(Alter.class);
            Mockito.when(f.env.getAlterInstance()).thenReturn(alter);
            Mockito.when(f.env.getBinlogManager()).thenReturn(Mockito.mock(BinlogManager.class));
            Mockito.when(f.env.getSchemaChangeHandler()).thenReturn(follower);
            try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
                for (long logId = 1; logId <= 2; logId++) {
                    JournalEntity entry = new JournalEntity();
                    entry.readFields(in);
                    EditLog.loadJournal(f.env, logId, entry);
                }
                Assertions.assertEquals(-1, in.read());
            }
            Mockito.verify(alter).replayReplaceTable(Mockito.argThat(log -> log.getNewTblId() == 11));
            CloudSchemaChangeJobV2 replayed = (CloudSchemaChangeJobV2) follower.getAlterJobsV2().get(1L);
            Assertions.assertTrue(replayed.isCancelCleanupPending());
            Assertions.assertEquals(33408, replayed.partitionIndexTabletMap.get(5L, 101L).size());
            f.mocked.when(Env::isCheckpointThread).thenReturn(true);
            Mockito.when(f.env.isMaster()).thenReturn(true);
            SchemaChangeHandler checkpoint = new SchemaChangeHandler();
            Mockito.when(f.env.getSchemaChangeHandler()).thenReturn(checkpoint);
            checkpoint.replayAlterJobV2(restore(pending));
            checkpoint.runAfterCatalogReady();
            CloudSchemaChangeJobV2 image = restore(checkpoint.getAlterJobsV2().get(1L));
            Assertions.assertTrue(image.isDone());
            Assertions.assertFalse(image.isExpire());
            Assertions.assertEquals(33408, image.partitionIndexTabletMap.get(5L, 101L).size());
            Mockito.verify(f.catalog, Mockito.never()).removeSchemaChangeJob(Mockito.anyLong(), Mockito.anyLong(),
                    Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong(),
                    Mockito.anyLong());
            Mockito.verify(f.catalog, Mockito.never()).dropMaterializedIndex(2L, 3L, List.of(101L), false);
        }
    }

    @Test
    public void testPartialFailureAndTakeoverFromImage() throws Exception {
        try (Fixture f = new Fixture()) {
            CloudSchemaChangeJobV2 job = runningJob();
            job.addTabletIdMap(5L, 101L, 9L, 8L);
            Mockito.when(f.catalog.removeSchemaChangeJob(1L, 2L, 3L, 100L, 101L, 5L, 8L, 9L))
                    .thenReturn(false, true);
            job.cancel("partial");
            Assertions.assertEquals(1, f.records.size());
            Assertions.assertTrue(job.isCancelCleanupPending());
            Mockito.verify(f.catalog, Mockito.never()).dropMaterializedIndex(2L, 3L, List.of(101L), false);
            SchemaChangeHandler handler = new SchemaChangeHandler();
            Mockito.when(f.env.getSchemaChangeHandler()).thenReturn(handler);
            Config.enable_cloud_schema_change_master_only_cleanup = false;
            CloudSchemaChangeJobV2 restored = restore(job);
            restored.finishedTimeMs = 1;
            handler.addAlterJobV2(restored);
            Mockito.when(f.env.isMaster()).thenReturn(false);
            for (int i = 0; i <= SchemaChangeHandler.CYCLE_COUNT_TO_CHECK_EXPIRE_SCHEMA_CHANGE_JOB; i++) {
                handler.runAfterCatalogReady();
            }
            Assertions.assertSame(restored, handler.runnableSchemaChangeJobV2.get(1L));
            Assertions.assertEquals(1, f.records.size());
            Mockito.when(f.env.isMaster()).thenReturn(true);
            handler.runAfterCatalogReady();
            handler.runAfterCatalogReady();
            Assertions.assertEquals(2, f.records.size());
            Assertions.assertTrue(restored.isCancelCleanupDone());
            Assertions.assertTrue(restored.isExpire());
            Assertions.assertTrue(restored.partitionIndexTabletMap.isEmpty());
            Mockito.verify(f.catalog, Mockito.times(2)).removeSchemaChangeJob(1L, 2L, 3L, 100L, 101L, 5L, 8L, 9L);
            Mockito.verify(f.catalog, Mockito.atLeastOnce()).removeSchemaChangeJob(1L, 2L, 3L, 100L, 101L, 5L, 6L, 7L);
            Mockito.verify(f.catalog).dropMaterializedIndex(2L, 3L, List.of(101L), false);
        }
    }

    @Test
    public void testLostCompletionAndDuplicateReplay() throws Exception {
        try (Fixture f = new Fixture()) {
            CloudSchemaChangeJobV2 job = runningJob();
            Mockito.doAnswer(invocation -> {
                CloudSchemaChangeJobV2 record = restore(invocation.getArgument(0));
                if (record.isCancelCleanupDone()) {
                    Assertions.assertTrue(job.isCancelCleanupPending());
                    Assertions.assertFalse(job.partitionIndexTabletMap.isEmpty());
                    throw new IllegalStateException("lost completion");
                }
                f.records.add(record);
                return null;
            }).when(f.editLog).logAlterJob(Mockito.any());
            Assertions.assertThrows(IllegalStateException.class, () -> job.cancel("lost completion"));
            Assertions.assertTrue(job.isCancelCleanupPending());
            CloudSchemaChangeJobV2 pending = f.records.get(0);
            CloudSchemaChangeJobV2 follower = runningJob();
            follower.partitionIndexTabletMap.clear();
            SchemaChangeHandler handler = new SchemaChangeHandler();
            Mockito.when(f.env.getSchemaChangeHandler()).thenReturn(handler);
            handler.getAlterJobsV2().put(1L, follower);
            handler.replayAlterJobV2(restore(pending));
            Assertions.assertSame(follower, handler.runnableSchemaChangeJobV2.get(1L));
            Mockito.doAnswer(invocation -> {
                f.records.add(restore(invocation.getArgument(0)));
                return null;
            }).when(f.editLog).logAlterJob(Mockito.any());
            handler.runAfterCatalogReady();
            Mockito.verify(f.catalog, Mockito.times(2)).removeSchemaChangeJob(1L, 2L, 3L, 100L, 101L, 5L, 6L, 7L);
            CloudSchemaChangeJobV2 completion = f.records.get(1);
            Mockito.clearInvocations(f.catalog);
            handler.replayAlterJobV2(completion);
            handler.replayAlterJobV2(pending);
            handler.replayAlterJobV2(completion);
            handler.runAfterCatalogReady();
            Assertions.assertTrue(follower.isCancelCleanupDone());
            Assertions.assertEquals(2, f.records.size());
            Mockito.verifyNoInteractions(f.catalog);

            BinlogManager manager = new BinlogManager();
            try (MockedConstruction<AlterJobRecord> events = Mockito.mockConstruction(AlterJobRecord.class)) {
                manager.addAlterJobV2(pending, 1L);
                Assertions.assertEquals(1, events.constructed().size());
                manager.addAlterJobV2(completion, 2L);
                Assertions.assertEquals(1, events.constructed().size());
            }
        }
    }

    @Test
    public void testLegacyReplayAfterUpgrade() throws Exception {
        try (Fixture f = new Fixture()) {
            Config.enable_cloud_schema_change_master_only_cleanup = false;
            runningJob().cancel("legacy");
            Assertions.assertEquals(1, f.records.size());
            Assertions.assertNull(f.records.get(0).cancelCleanupPending);
            Config.enable_cloud_schema_change_master_only_cleanup = true;
            Mockito.when(f.env.isMaster()).thenReturn(false);
            runningJob().replay(f.records.get(0));
            Mockito.verify(f.catalog, Mockito.times(2)).removeSchemaChangeJob(1L, 2L, 3L, 100L, 101L, 5L, 6L, 7L);
        }
    }
}
