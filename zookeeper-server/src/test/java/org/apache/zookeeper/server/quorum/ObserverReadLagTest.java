/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.zookeeper.server.quorum;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.util.Collections;
import org.apache.jute.BinaryOutputArchive;
import org.apache.zookeeper.KeeperException.Code;
import org.apache.zookeeper.ZooDefs.OpCode;
import org.apache.zookeeper.metrics.MetricsUtils;
import org.apache.zookeeper.metrics.impl.DefaultMetricsProvider;
import org.apache.zookeeper.proto.GetDataRequest;
import org.apache.zookeeper.proto.ReplyHeader;
import org.apache.zookeeper.server.Request;
import org.apache.zookeeper.server.RequestProcessor;
import org.apache.zookeeper.server.RequestRecord;
import org.apache.zookeeper.server.ServerCnxn;
import org.apache.zookeeper.server.ServerMetrics;
import org.apache.zookeeper.server.ZKDatabase;
import org.apache.zookeeper.server.persistence.FileTxnSnapLog;
import org.apache.zookeeper.server.util.ZxidUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests the Observer read-lag guard without starting an election or opening
 * network connections: packets are fed straight into
 * {@link Observer#processPacket}, applied positions are set on the database,
 * and read requests are pushed through
 * {@link ObserverRequestProcessor#processRequest}.
 */
public class ObserverReadLagTest {

    private static final long THRESHOLD_NONE = -1L;

    private ObserverZooKeeperServer zks;
    private Observer observer;
    private ZKDatabase zkDatabase;
    private final ByteArrayOutputStream leaderOut = new ByteArrayOutputStream();

    private void setUp(File tmpDir) throws Exception {
        ServerMetrics.metricsProviderInitialized(new DefaultMetricsProvider());
        ServerMetrics.getMetrics().resetAll();
        Learner.setAsyncSending(false);

        QuorumPeer self = mock(QuorumPeer.class);
        zkDatabase = new ZKDatabase(new FileTxnSnapLog(tmpDir, tmpDir));

        zks = mock(ObserverZooKeeperServer.class);
        when(zks.getServerId()).thenReturn(1L);
        when(zks.getZKDatabase()).thenReturn(zkDatabase);
        when(zks.getTouchSnapshot()).thenReturn(Collections.emptyMap());
        when(zks.authWriteRequest(any())).thenReturn(true);

        observer = new Observer(self, zks);
        when(zks.getObserver()).thenReturn(observer);

        // Replace the quorum streams with in-memory ones, as LearnerTest does.
        observer.leaderOs = BinaryOutputArchive.getArchive(leaderOut);
        observer.bufferedOutput = new BufferedOutputStream(leaderOut);
    }

    @AfterEach
    public void tearDown() {
        Observer.setMaxReadLagTxns(THRESHOLD_NONE);
        Learner.setAsyncSending(false);
    }

    private void setAppliedZxid(long zxid) {
        zkDatabase.setlastProcessedZxid(zxid);
    }

    private void deliverPing(long zxid) throws Exception {
        observer.processPacket(new QuorumPacket(Leader.PING, zxid, null, null));
    }

    private Request readRequest(int opCode, ServerCnxn cnxn) {
        return new Request(cnxn, 0x11, 1, opCode, RequestRecord.fromRecord(new GetDataRequest("/p", false)),
            Collections.emptyList());
    }

    private ServerCnxn recordingCnxn(ReplyHeader[] sink) throws Exception {
        ServerCnxn cnxn = mock(ServerCnxn.class);
        doAnswer(invocation -> {
            sink[0] = invocation.getArgument(0);
            return 0;
        }).when(cnxn).sendResponse(any(), any(), any());
        return cnxn;
    }

    @Test
    public void testLagComputationWithinSameEpoch(@TempDir File tmpDir) throws Exception {
        setUp(tmpDir);
        assertEquals(36L, Observer.computeLagTxns(
            ZxidUtils.makeZxid(5, 0x64), ZxidUtils.makeZxid(5, 0x40)));
        // Never negative.
        assertEquals(0L, Observer.computeLagTxns(
            ZxidUtils.makeZxid(5, 0x40), ZxidUtils.makeZxid(5, 0x64)));
    }

    @Test
    public void testLagComputationAcrossEpochs(@TempDir File tmpDir) throws Exception {
        setUp(tmpDir);
        // The observer has synced into the new epoch, so the new epoch's
        // counter is the lag; the old epoch's committed work has arrived.
        assertEquals(0L, Observer.computeLagTxns(
            ZxidUtils.makeZxid(5, 0), ZxidUtils.makeZxid(4, 0x2a)));
        assertEquals(3L, Observer.computeLagTxns(
            ZxidUtils.makeZxid(5, 3), ZxidUtils.makeZxid(4, 0x2a)));
        // An advertised position older than the applied one means no lag.
        assertEquals(0L, Observer.computeLagTxns(
            ZxidUtils.makeZxid(4, 0x2a), ZxidUtils.makeZxid(5, 3)));
    }

    @Test
    public void testObserverMasterPositions(@TempDir File tmpDir) throws Exception {
        setUp(tmpDir);
        // An ObserverMaster that has not sent anything yet advertises 0.
        assertEquals(0L, Observer.computeLagTxns(0L, ZxidUtils.makeZxid(5, 0x50)));
        // A committed position behind the locally applied one is no lag.
        assertEquals(0L, Observer.computeLagTxns(
            ZxidUtils.makeZxid(5, 0x40), ZxidUtils.makeZxid(5, 0x50)));
    }

    @Test
    public void testUnknownPositionIsReportedAsUnknown(@TempDir File tmpDir) throws Exception {
        setUp(tmpDir);
        assertEquals(Observer.UNKNOWN_ZXID_POSITION,
            Observer.computeLagTxns(Observer.UNKNOWN_ZXID_POSITION, 0L));
        assertEquals(Observer.UNKNOWN_ZXID_POSITION,
            Observer.computeLagTxns(0L, Observer.UNKNOWN_ZXID_POSITION));

        // Before the first PING, even with a zero threshold, reads are
        // admitted because the position of the master is unknown.
        Observer.setMaxReadLagTxns(0);
        assertEquals(Observer.UNKNOWN_ZXID_POSITION, observer.getReadLagTxns());
        assertFalse(observer.isReadRejected(OpCode.getData));
    }

    @Test
    public void testPingRecordsAdvertisedPositionAndMetric(@TempDir File tmpDir) throws Exception {
        setUp(tmpDir);
        setAppliedZxid(ZxidUtils.makeZxid(5, 0x40));

        deliverPing(ZxidUtils.makeZxid(5, 0x64));

        assertEquals(36L, observer.getReadLagTxns());
        assertEquals(36L, MetricsUtils.currentServerMetrics().get("max_observer_read_lag"));
    }

    @Test
    public void testThresholdIsInclusive(@TempDir File tmpDir) throws Exception {
        setUp(tmpDir);
        setAppliedZxid(ZxidUtils.makeZxid(5, 0x40));
        deliverPing(ZxidUtils.makeZxid(5, 0x64));

        // Lag is 36; a threshold equal to the lag admits the read.
        Observer.setMaxReadLagTxns(36);
        assertFalse(observer.isReadRejected(OpCode.getData));

        Observer.setMaxReadLagTxns(40);
        assertFalse(observer.isReadRejected(OpCode.getData));

        Observer.setMaxReadLagTxns(30);
        assertTrue(observer.isReadRejected(OpCode.getData));

        Observer.setMaxReadLagTxns(0);
        assertTrue(observer.isReadRejected(OpCode.getData));
    }

    @Test
    public void testAppliedPositionIsReadAtDecisionTime(@TempDir File tmpDir) throws Exception {
        setUp(tmpDir);
        Observer.setMaxReadLagTxns(30);
        setAppliedZxid(ZxidUtils.makeZxid(5, 0x40));
        deliverPing(ZxidUtils.makeZxid(5, 0x64));
        assertTrue(observer.isReadRejected(OpCode.getData));

        // No further PING, but the observer catches up in the meantime.
        setAppliedZxid(ZxidUtils.makeZxid(5, 0x5a));
        assertEquals(10L, observer.getReadLagTxns());
        assertFalse(observer.isReadRejected(OpCode.getData));
    }

    @Test
    public void testNewLeaderFirstPingIsZeroLag(@TempDir File tmpDir) throws Exception {
        setUp(tmpDir);
        // The observer is still on the old epoch when the new leader's first
        // PING arrives; the counter of the new epoch is zero.
        setAppliedZxid(ZxidUtils.makeZxid(4, 0x2a));
        Observer.setMaxReadLagTxns(0);
        deliverPing(ZxidUtils.makeZxid(5, 0));
        assertEquals(0L, observer.getReadLagTxns());
        assertFalse(observer.isReadRejected(OpCode.getData));

        deliverPing(ZxidUtils.makeZxid(5, 3));
        assertEquals(3L, observer.getReadLagTxns());
        assertTrue(observer.isReadRejected(OpCode.getData));
    }

    @Test
    public void testResetPingPositionRequiresNewPing(@TempDir File tmpDir) throws Exception {
        setUp(tmpDir);
        Observer.setMaxReadLagTxns(30);
        setAppliedZxid(ZxidUtils.makeZxid(5, 0x40));
        deliverPing(ZxidUtils.makeZxid(5, 0x64));
        assertTrue(observer.isReadRejected(OpCode.getData));

        observer.resetPingPosition();

        assertEquals(Observer.UNKNOWN_ZXID_POSITION, observer.getReadLagTxns());
        assertFalse(observer.isReadRejected(OpCode.getData));

        // After catching up and reconnecting, the next PING is applied again.
        setAppliedZxid(ZxidUtils.makeZxid(5, 0x64));
        deliverPing(ZxidUtils.makeZxid(5, 0x64));
        assertFalse(observer.isReadRejected(OpCode.getData));
    }

    @Test
    public void testDisabledGuardAdmitsEverything(@TempDir File tmpDir) throws Exception {
        setUp(tmpDir);
        Observer.setMaxReadLagTxns(THRESHOLD_NONE);
        setAppliedZxid(ZxidUtils.makeZxid(5, 0x40));
        deliverPing(ZxidUtils.makeZxid(5, 0x64));

        assertFalse(observer.isReadRejected(OpCode.getData));
        assertFalse(observer.isReadRejected(OpCode.multiRead));
    }

    @Test
    public void testNonGuardedOperationsAreNeverRejected(@TempDir File tmpDir) throws Exception {
        setUp(tmpDir);
        Observer.setMaxReadLagTxns(0);
        setAppliedZxid(ZxidUtils.makeZxid(5, 0x40));
        deliverPing(ZxidUtils.makeZxid(5, 0x64));

        // Administrative, session and write operations stay available.
        assertFalse(observer.isReadRejected(OpCode.ping));
        assertFalse(observer.isReadRejected(OpCode.sync));
        assertFalse(observer.isReadRejected(OpCode.setWatches));
        assertFalse(observer.isReadRejected(OpCode.setWatches2));
        assertFalse(observer.isReadRejected(OpCode.addWatch));
        assertFalse(observer.isReadRejected(OpCode.removeWatches));
        assertFalse(observer.isReadRejected(OpCode.checkWatches));
        assertFalse(observer.isReadRejected(OpCode.whoAmI));
        assertFalse(observer.isReadRejected(OpCode.createSession));
        assertFalse(observer.isReadRejected(OpCode.closeSession));
        assertFalse(observer.isReadRejected(OpCode.setData));
        assertFalse(observer.isReadRejected(OpCode.create));

        // ... and so are all the guarded reads.
        assertTrue(observer.isReadRejected(OpCode.getData));
        assertTrue(observer.isReadRejected(OpCode.exists));
        assertTrue(observer.isReadRejected(OpCode.getChildren));
        assertTrue(observer.isReadRejected(OpCode.getChildren2));
        assertTrue(observer.isReadRejected(OpCode.getAllChildrenNumber));
        assertTrue(observer.isReadRejected(OpCode.getACL));
        assertTrue(observer.isReadRejected(OpCode.getEphemerals));
        assertTrue(observer.isReadRejected(OpCode.multiRead));
    }

    @Test
    public void testProcessorRejectsLaggingRead(@TempDir File tmpDir) throws Exception {
        setUp(tmpDir);
        Observer.setMaxReadLagTxns(30);
        setAppliedZxid(ZxidUtils.makeZxid(5, 0x40));
        deliverPing(ZxidUtils.makeZxid(5, 0x64));

        ReplyHeader[] hdr = new ReplyHeader[1];
        ServerCnxn cnxn = recordingCnxn(hdr);
        RequestProcessor next = mock(RequestProcessor.class);
        ObserverRequestProcessor processor = new ObserverRequestProcessor(zks, next);
        processor.start();
        try {
            processor.processRequest(readRequest(OpCode.getData, cnxn));

            verify(cnxn, timeout(5_000)).sendResponse(any(), any(), any());
            assertNotNull(hdr[0]);
            assertEquals(Code.THROTTLEDOP.intValue(), hdr[0].getErr());
            verify(next, never()).processRequest(any());
        } finally {
            processor.shutdown();
        }
        assertEquals(1L, ServerMetrics.getMetrics().OBSERVER_READ_REJECTED.get());
    }

    @Test
    public void testProcessorAdmitsCaughtUpRead(@TempDir File tmpDir) throws Exception {
        setUp(tmpDir);
        Observer.setMaxReadLagTxns(30);
        setAppliedZxid(ZxidUtils.makeZxid(5, 0x40));
        deliverPing(ZxidUtils.makeZxid(5, 0x64));
        // Caught up before the request is handled.
        setAppliedZxid(ZxidUtils.makeZxid(5, 0x5a));

        ReplyHeader[] hdr = new ReplyHeader[1];
        ServerCnxn cnxn = recordingCnxn(hdr);
        RequestProcessor next = mock(RequestProcessor.class);
        ObserverRequestProcessor processor = new ObserverRequestProcessor(zks, next);
        processor.start();
        try {
            Request request = readRequest(OpCode.getData, cnxn);
            processor.processRequest(request);

            verify(next, timeout(5_000)).processRequest(request);
            verify(cnxn, never()).sendResponse(any(), any(), any());
        } finally {
            processor.shutdown();
        }
        assertEquals(0L, ServerMetrics.getMetrics().OBSERVER_READ_REJECTED.get());
    }

    @Test
    public void testProcessorDoesNotRejectNonReadOperations(@TempDir File tmpDir) throws Exception {
        setUp(tmpDir);
        Observer.setMaxReadLagTxns(0);
        setAppliedZxid(ZxidUtils.makeZxid(5, 0x40));
        deliverPing(ZxidUtils.makeZxid(5, 0x64));

        ReplyHeader[] hdr = new ReplyHeader[1];
        ServerCnxn cnxn = recordingCnxn(hdr);
        RequestProcessor next = mock(RequestProcessor.class);
        ObserverRequestProcessor processor = new ObserverRequestProcessor(zks, next);
        processor.start();
        try {
            Request ping = new Request(cnxn, 0x11, 2, OpCode.ping, null, Collections.emptyList());
            Request sync = new Request(cnxn, 0x11, 3, OpCode.sync, null, Collections.emptyList());
            processor.processRequest(ping);
            processor.processRequest(sync);

            verify(next, timeout(5_000)).processRequest(ping);
            verify(next, timeout(5_000)).processRequest(sync);
            verify(cnxn, never()).sendResponse(any(), any(), any());
        } finally {
            processor.shutdown();
        }
        assertEquals(0L, ServerMetrics.getMetrics().OBSERVER_READ_REJECTED.get());
    }
}
