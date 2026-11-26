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

import static java.nio.charset.StandardCharsets.UTF_8;
import java.nio.ByteBuffer;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.jute.Record;
import org.apache.zookeeper.ZooDefs.OpCode;
import org.apache.zookeeper.common.Time;
import org.apache.zookeeper.server.ObserverBean;
import org.apache.zookeeper.server.Request;
import org.apache.zookeeper.server.ServerMetrics;
import org.apache.zookeeper.server.TxnLogEntry;
import org.apache.zookeeper.server.quorum.QuorumPeer.QuorumServer;
import org.apache.zookeeper.server.quorum.flexible.QuorumVerifier;
import org.apache.zookeeper.server.util.SerializeUtils;
import org.apache.zookeeper.server.util.ZxidUtils;
import org.apache.zookeeper.txn.SetDataTxn;
import org.apache.zookeeper.txn.TxnDigest;
import org.apache.zookeeper.txn.TxnHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Observers are peers that do not take part in the atomic broadcast protocol.
 * Instead, they are informed of successful proposals by the Leader. Observers
 * therefore naturally act as a relay point for publishing the proposal stream
 * and can relieve Followers of some of the connection load. Observers may
 * submit proposals, but do not vote in their acceptance.
 *
 * See ZOOKEEPER-368 for a discussion of this feature.
 */
public class Observer extends Learner {

    private static final Logger LOG = LoggerFactory.getLogger(Observer.class);

    /**
     * When observer lost its connection with the leader, it waits for 0 to the
     * specified value before trying to reconnect with the leader. So that
     * the entire observer fleet won't try to run leader election and reconnect
     * to the leader at once. Default value is zero.
     */
    public static final String OBSERVER_RECONNECT_DELAY_MS = "zookeeper.observer.reconnectDelayMs";

    /**
     * Delay the Observer's participation in a leader election upon disconnect
     * so as to prevent unexpected additional load on the voting peers during
     * the process. Default value is 200.
     */
    public static final String OBSERVER_ELECTION_DELAY_MS = "zookeeper.observer.election.DelayMs";

    /**
     * Maximum number of transactions an Observer is allowed to lag behind the
     * position reported by its learner master before read requests that expose
     * the contents of the data tree are rejected. A missing or negative value
     * disables the guard (the default), and zero only admits reads that are
     * fully caught up.
     */
    public static final String OBSERVER_MAX_READ_LAG = "zookeeper.observer.maxReadLag";

    /**
     * Sentinel meaning "no position is known yet". Valid zxids are never
     * negative, so this cannot collide with a position reported by a master.
     */
    public static final long UNKNOWN_ZXID_POSITION = -1L;

    private static final long reconnectDelayMs;

    private static volatile long observerElectionDelayMs;

    /**
     * Threshold for {@link #OBSERVER_MAX_READ_LAG}, in transactions. A
     * negative value disables the read guard.
     */
    private static volatile long maxReadLagTxns;

    static {
        reconnectDelayMs = Long.getLong(OBSERVER_RECONNECT_DELAY_MS, 0);
        LOG.info("{} = {}", OBSERVER_RECONNECT_DELAY_MS, reconnectDelayMs);
        observerElectionDelayMs = Long.getLong(OBSERVER_ELECTION_DELAY_MS, 200);
        LOG.info("{} = {}", OBSERVER_ELECTION_DELAY_MS , observerElectionDelayMs);
        maxReadLagTxns = Long.getLong(OBSERVER_MAX_READ_LAG, -1L);
        LOG.info("{} = {}", OBSERVER_MAX_READ_LAG, maxReadLagTxns);
    }

    /**
     * The position advertised by the learner master in the most recent PING,
     * or {@link #UNKNOWN_ZXID_POSITION} if no PING has been seen on the
     * current connection. Written by the QuorumPeer thread that reads packets
     * from the master and read by ObserverRequestProcessor threads.
     *
     * <p>The meaning of this value depends on who is the learner master: for a
     * Leader it is {@code lastProposed} (which includes proposals that are not
     * committed yet), and for an ObserverMaster it is the zxid of the last
     * committed packet that was sent to observers (zero before the first one).
     */
    private volatile long lastPingZxid = UNKNOWN_ZXID_POSITION;

    /**
     * Reads the current read-lag of this Observer, in transactions.
     *
     * <p>The advertised position is read first and the locally applied
     * position second. Both fields are volatile, and the applied position only
     * moves forward, so a concurrent commit between the two reads can only
     * make the computed lag smaller than the true lag. Underestimating is the
     * safe direction: a read may be admitted while slightly stale, but a read
     * is never rejected on the strength of a stale applied position.
     *
     * @return the lag in transactions, or {@link #UNKNOWN_ZXID_POSITION} when
     *         no PING has been observed on the current connection yet
     */
    public long getReadLagTxns() {
        long proposed = lastPingZxid;
        if (proposed == UNKNOWN_ZXID_POSITION) {
            return UNKNOWN_ZXID_POSITION;
        }
        long applied = zk.getZKDatabase().getDataTreeLastProcessedZxid();
        return computeLagTxns(proposed, applied);
    }

    /**
     * Computes how many transactions behind {@code proposedZxid} the
     * {@code appliedZxid} position is.
     *
     * <p>Within one epoch the difference of the two counters is used. When the
     * advertised position belongs to a newer epoch than the applied position,
     * the observer has completed synchronization and everything committed in
     * the old epoch is known to have arrived, so the new epoch's counter is
     * used directly. A position from an older epoch is treated as no lag.
     * Any negative result is clamped to zero.
     */
    static long computeLagTxns(long proposedZxid, long appliedZxid) {
        if (proposedZxid == UNKNOWN_ZXID_POSITION || appliedZxid == UNKNOWN_ZXID_POSITION) {
            return UNKNOWN_ZXID_POSITION;
        }
        long proposedEpoch = ZxidUtils.getEpochFromZxid(proposedZxid);
        long appliedEpoch = ZxidUtils.getEpochFromZxid(appliedZxid);
        if (proposedEpoch < appliedEpoch) {
            return 0;
        }
        long lag = (proposedEpoch == appliedEpoch)
            ? ZxidUtils.getCounterFromZxid(proposedZxid) - ZxidUtils.getCounterFromZxid(appliedZxid)
            : ZxidUtils.getCounterFromZxid(proposedZxid);
        return Math.max(lag, 0);
    }

    /**
     * Records a position advertised by the learner master in a PING and
     * publishes the resulting lag. Called on the thread that reads packets
     * from the master.
     */
    private void onPingReceived(long zxid) {
        lastPingZxid = zxid;
        long lag = getReadLagTxns();
        if (lag != UNKNOWN_ZXID_POSITION) {
            ServerMetrics.getMetrics().OBSERVER_READ_LAG.add(lag);
        }
    }

    /**
     * Forgets the advertised position. Must be invoked whenever the connection
     * to the learner master ends so that a value from a previous connection
     * cannot be reused while the observer resynchronizes.
     */
    void resetPingPosition() {
        lastPingZxid = UNKNOWN_ZXID_POSITION;
    }

    /**
     * @return the position most recently advertised by the learner master, or
     *         {@link #UNKNOWN_ZXID_POSITION} if none has been seen yet
     */
    public long getLastPingZxid() {
        return lastPingZxid;
    }

    public static long getMaxReadLagTxns() {
        return maxReadLagTxns;
    }

    // VisibleForTesting
    static void setMaxReadLagTxns(long maxReadLag) {
        maxReadLagTxns = maxReadLag;
        LOG.info("{} = {}", OBSERVER_MAX_READ_LAG, maxReadLagTxns);
    }

    /**
     * Returns whether {@code opCode} is a read request whose response exposes
     * the contents of the data tree, and is therefore subject to the read
     * guard.
     *
     * <p>{@link Request#isQuorum()} must not be used here: most of the
     * requests that are exempt (ping, sync, setWatches, whoAmI, ...) also
     * report {@code false} to that method, so it cannot distinguish them from
     * the guarded reads.
     */
    public static boolean isLagGuardedRead(int opCode) {
        switch (opCode) {
        case OpCode.getData:
        case OpCode.exists:
        case OpCode.getChildren:
        case OpCode.getChildren2:
        case OpCode.getAllChildrenNumber:
        case OpCode.getACL:
        case OpCode.getEphemerals:
        case OpCode.multiRead:
            return true;
        default:
            return false;
        }
    }

    /**
     * Decides whether a read request must be rejected because this Observer is
     * too far behind its learner master. Guarding is disabled when the
     * threshold is negative; a lag of exactly the threshold is admitted, and
     * an unknown position is admitted (the observer has not received a PING
     * since connecting).
     */
    public boolean isReadRejected(int opCode) {
        long threshold = maxReadLagTxns;
        if (threshold < 0 || !isLagGuardedRead(opCode)) {
            return false;
        }
        long lag = getReadLagTxns();
        return lag != UNKNOWN_ZXID_POSITION && lag > threshold;
    }

    /**
     * next learner master to try, when specified
     */
    private static final AtomicReference<QuorumPeer.QuorumServer> nextLearnerMaster = new AtomicReference<>();

    private QuorumPeer.QuorumServer currentLearnerMaster = null;

    Observer(QuorumPeer self, ObserverZooKeeperServer observerZooKeeperServer) {
        this.self = self;
        this.zk = observerZooKeeperServer;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append("Observer ").append(sock);
        sb.append(" pendingRevalidationCount:").append(pendingRevalidations.size());
        return sb.toString();
    }

    /**
     * the main method called by the observer to observe the leader
     * @throws Exception
     */
    void observeLeader() throws Exception {
        zk.registerJMX(new ObserverBean(this, zk), self.jmxLocalPeerBean);
        long connectTime = 0;
        boolean completedSync = false;
        try {
            self.setZabState(QuorumPeer.ZabState.DISCOVERY);
            QuorumServer master = findLearnerMaster();
            try {
                connectToLeader(master.addr, master.hostname);
                connectTime = System.currentTimeMillis();
                long newLeaderZxid = registerWithLeader(Leader.OBSERVERINFO);
                if (self.isReconfigStateChange()) {
                    throw new Exception("learned about role change");
                }

                final long startTime = Time.currentElapsedTime();
                self.setLeaderAddressAndId(master.addr, master.getId());
                self.setZabState(QuorumPeer.ZabState.SYNCHRONIZATION);
                syncWithLeader(newLeaderZxid);
                self.setZabState(QuorumPeer.ZabState.BROADCAST);
                completedSync = true;
                final long syncTime = Time.currentElapsedTime() - startTime;
                ServerMetrics.getMetrics().OBSERVER_SYNC_TIME.add(syncTime);
                QuorumPacket qp = new QuorumPacket();
                while (this.isRunning() && nextLearnerMaster.get() == null) {
                    readPacket(qp);
                    processPacket(qp);
                }
            } catch (Exception e) {
                LOG.warn("Exception when observing the leader", e);
                closeSocket();

                // clear pending revalidations
                pendingRevalidations.clear();
            }
        } finally {
            currentLearnerMaster = null;
            // The advertised position belongs to the connection that just
            // ended; it must not be reused while reconnecting and resyncing.
            resetPingPosition();
            zk.unregisterJMX(this);
            if (connectTime != 0) {
                long connectionDuration = System.currentTimeMillis() - connectTime;

                LOG.info(
                    "Disconnected from leader (with address: {}). Was connected for {}ms. Sync state: {}",
                    leaderAddr,
                    connectionDuration,
                    completedSync);
                messageTracker.dumpToLog(leaderAddr.toString());
            }
        }
    }

    private QuorumServer findLearnerMaster() {
        QuorumPeer.QuorumServer prescribedLearnerMaster = nextLearnerMaster.getAndSet(null);
        if (prescribedLearnerMaster != null
            && self.validateLearnerMaster(Long.toString(prescribedLearnerMaster.id)) == null) {
            LOG.warn("requested next learner master {} is no longer valid", prescribedLearnerMaster);
            prescribedLearnerMaster = null;
        }
        final QuorumPeer.QuorumServer master = (prescribedLearnerMaster == null)
            ? self.findLearnerMaster(findLeader())
            : prescribedLearnerMaster;
        currentLearnerMaster = master;
        if (master == null) {
            LOG.warn("No learner master found");
        } else {
            LOG.info("Observing new leader sid={} addr={}", master.id, master.addr);
        }
        return master;
    }

    /**
     * Controls the response of an observer to the receipt of a quorumpacket
     * @param qp
     * @throws Exception
     */
    protected void processPacket(QuorumPacket qp) throws Exception {
        TxnLogEntry logEntry;
        TxnHeader hdr;
        TxnDigest digest;
        Record txn;
        switch (qp.getType()) {
        case Leader.PING:
            // Remember where the master says it is before replying, so the
            // guard can use the position even if writing the reply blocks.
            onPingReceived(qp.getZxid());
            ping(qp);
            break;
        case Leader.PROPOSAL:
            LOG.warn("Ignoring proposal");
            break;
        case Leader.COMMIT:
            LOG.warn("Ignoring commit");
            break;
        case Leader.UPTODATE:
            LOG.error("Received an UPTODATE message after Observer started");
            break;
        case Leader.REVALIDATE:
            revalidate(qp);
            break;
        case Leader.SYNC:
            ((ObserverZooKeeperServer) zk).sync();
            break;
        case Leader.INFORM:
            ServerMetrics.getMetrics().LEARNER_COMMIT_RECEIVED_COUNT.add(1);
            logEntry = SerializeUtils.deserializeTxn(qp.getData());
            Request request = logEntry.toRequest();
            request.logLatency(ServerMetrics.getMetrics().COMMIT_PROPAGATION_LATENCY);
            ObserverZooKeeperServer obs = (ObserverZooKeeperServer) zk;
            obs.commitRequest(request);
            break;
        case Leader.INFORMANDACTIVATE:
            // get new designated leader from (current) leader's message
            ByteBuffer buffer = ByteBuffer.wrap(qp.getData());
            long suggestedLeaderId = buffer.getLong();

            byte[] remainingdata = new byte[buffer.remaining()];
            buffer.get(remainingdata);
            logEntry = SerializeUtils.deserializeTxn(remainingdata);
            txn = logEntry.getTxn();
            QuorumVerifier qv = self.configFromString(new String(((SetDataTxn) txn).getData(), UTF_8));

            request = logEntry.toRequest();
            obs = (ObserverZooKeeperServer) zk;

            boolean majorChange = self.processReconfig(qv, suggestedLeaderId, qp.getZxid(), true);

            obs.commitRequest(request);

            if (majorChange) {
                throw new Exception("changes proposed in reconfig");
            }
            break;
        default:
            LOG.warn("Unknown packet type: {}", LearnerHandler.packetToString(qp));
            break;
        }
    }

    /**
     * Shutdown the Observer.
     */
    public void shutdown() {
        LOG.info("shutdown Observer");
        super.shutdown();
    }

    static void waitForReconnectDelay() {
        waitForReconnectDelayHelper(reconnectDelayMs);
    }

    static void waitForObserverElectionDelay() {
        waitForReconnectDelayHelper(observerElectionDelayMs);
    }

    private static void waitForReconnectDelayHelper(long delayValueMs) {
        if (delayValueMs > 0) {
            long randomDelay = ThreadLocalRandom.current().nextLong(delayValueMs);
            LOG.info("Waiting for {} ms before reconnecting with the leader", randomDelay);
            try {
                Thread.sleep(randomDelay);
            } catch (InterruptedException e) {
                LOG.warn("Interrupted while waiting", e);
            }
        }
    }

    public long getLearnerMasterId() {
        QuorumPeer.QuorumServer current = currentLearnerMaster;
        return current == null ? -1 : current.id;
    }

    /**
     * Prompts the Observer to disconnect from its current learner master and reconnect
     * to the specified server. If that connection attempt fails, the Observer will
     * fail over to the next available learner master.
     */
    public boolean setLearnerMaster(String learnerMaster) {
        final QuorumPeer.QuorumServer server = self.validateLearnerMaster(learnerMaster);
        if (server == null) {
            return false;
        } else if (server.equals(currentLearnerMaster)) {
            LOG.info("Already connected to requested learner master sid={} addr={}", server.id, server.addr);
            return true;
        } else {
            LOG.info("Requesting disconnect and reconnect to new learner master sid={} addr={}", server.id, server.addr);
            nextLearnerMaster.set(server);
            return true;
        }
    }

    public QuorumPeer.QuorumServer getCurrentLearnerMaster() {
        return currentLearnerMaster;
    }

    public static long getObserverElectionDelayMs() {
        return observerElectionDelayMs;
    }

    public static void setObserverElectionDelayMs(long electionDelayMs) {
        observerElectionDelayMs = electionDelayMs;
        LOG.info("{} = {}", OBSERVER_ELECTION_DELAY_MS, observerElectionDelayMs);
    }

}

