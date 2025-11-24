/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.connect.channel;

import java.time.OffsetDateTime;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.events.DataComplete;
import org.apache.iceberg.connect.events.DataWritten;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.connect.events.TopicPartitionOffset;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class CommitState {
  private static final Logger LOG = LoggerFactory.getLogger(CommitState.class);

  private static final int MAX_COMMIT_RETRIES = 3;

  private final Object lock = new Object();
  // Use synchronizedList to make buffers thread-safe for concurrent access
  private final List<Envelope> commitBuffer = Collections.synchronizedList(Lists.newArrayList());
  private final List<DataComplete> readyBuffer = Collections.synchronizedList(Lists.newArrayList());
  private final List<Envelope> preCommitBuffer = Collections.synchronizedList(Lists.newArrayList());
  private long startTime;
  private long preCommitStartTime;
  private UUID currentCommitId;
  private boolean preCommitSent = false;
  private boolean preCommitComplete = false;
  private boolean commitInProgress = false;
  private int retryCount = 0;
  private final IcebergSinkConfig config;

  CommitState(IcebergSinkConfig config) {
    this.config = config;
  }

  void addResponse(Envelope envelope) {
    commitBuffer.add(envelope);
    if (!isCommitInProgress()) {
      DataWritten dataWritten = (DataWritten) envelope.event().payload();
      LOG.warn(
          "Received commit response when no commit in progress, this can happen during recovery. Commit ID: {}",
          dataWritten.commitId());
    }
  }

  void addReady(Envelope envelope) {
    DataComplete dataComplete = (DataComplete) envelope.event().payload();
    readyBuffer.add(dataComplete);
    if (!isCommitInProgress()) {
      LOG.warn(
          "Received commit ready when no commit in progress, this can happen during recovery. Commit ID: {}",
          dataComplete.commitId());
    }
  }

  UUID currentCommitId() {
    return currentCommitId;
  }

  boolean isCommitInProgress() {
    return currentCommitId != null;
  }

  boolean isCommitIntervalReached() {
    if (startTime == 0) {
      startTime = System.currentTimeMillis();
    }

    return (!isCommitInProgress()
        && System.currentTimeMillis() - startTime >= config.commitIntervalMs());
  }

  void startNewCommit() {
    currentCommitId = UUID.randomUUID();
    startTime = System.currentTimeMillis();
  }

  void endCurrentCommit() {
    synchronized (lock) {
      readyBuffer.clear();
      preCommitBuffer.clear();
      commitBuffer.clear();
      currentCommitId = null;
      preCommitSent = false;
      preCommitComplete = false;
      commitInProgress = false;
      preCommitStartTime = 0;
      retryCount = 0;
    }
  }

  void clearResponses() {
    commitBuffer.clear();
  }

  boolean isCommitTimedOut() {
    if (!isCommitInProgress()) {
      return false;
    }

    if (System.currentTimeMillis() - startTime > config.commitTimeoutMs()) {
      LOG.info("Commit timeout reached. Commit ID: {}", currentCommitId);
      return true;
    }
    return false;
  }

  boolean isCommitReady(int expectedPartitionCount) {
    if (!isCommitInProgress()) {
      return false;
    }

    // Synchronize on readyBuffer during iteration to prevent ConcurrentModificationException
    int receivedPartitionCount;
    synchronized (readyBuffer) {
      receivedPartitionCount =
          readyBuffer.stream()
              .filter(payload -> payload.commitId().equals(currentCommitId))
              .mapToInt(payload -> payload.assignments().size())
              .sum();
    }

    if (receivedPartitionCount >= expectedPartitionCount) {
      LOG.info(
          "Commit {} ready, received responses for all {} partitions",
          currentCommitId,
          receivedPartitionCount);
      return true;
    }

    LOG.info(
        "Commit {} not ready, received responses for {} of {} partitions, waiting for more",
        currentCommitId,
        receivedPartitionCount,
        expectedPartitionCount);

    return false;
  }

  Map<TableReference, List<Envelope>> tableCommitMap() {
    // Use LinkedHashMap to preserve order and remove duplicates by partition+offset
    Map<String, Envelope> uniqueEnvelopes = new java.util.LinkedHashMap<>();

    // Add preCommitBuffer first, then commitBuffer
    // If there are duplicates, keep the first one (from preCommitBuffer)
    // Filter by currentCommitId to prevent mixing data from different commits
    // Synchronize on buffers during iteration to prevent ConcurrentModificationException
    synchronized (preCommitBuffer) {
      synchronized (commitBuffer) {
        java.util.stream.Stream.concat(preCommitBuffer.stream(), commitBuffer.stream())
            .filter(
                env -> {
                  DataWritten dataWritten = (DataWritten) env.event().payload();
                  return dataWritten.commitId().equals(currentCommitId);
                })
            .forEach(
                env -> {
                  String key = env.partition() + "-" + env.offset();
                  uniqueEnvelopes.putIfAbsent(key, env);
                });
      }
    }

    return uniqueEnvelopes.values().stream()
        .collect(
            Collectors.groupingBy(
                envelope -> ((DataWritten) envelope.event().payload()).tableReference()));
  }

  OffsetDateTime validThroughTs(boolean partialCommit) {
    // Synchronize on readyBuffer during iteration to prevent ConcurrentModificationException
    OffsetDateTime result;
    synchronized (readyBuffer) {
      boolean hasValidThroughTs =
          !partialCommit
              && readyBuffer.stream()
                  .flatMap(event -> event.assignments().stream())
                  .allMatch(offset -> offset.timestamp() != null);

      if (hasValidThroughTs) {
        result =
            readyBuffer.stream()
                .flatMap(event -> event.assignments().stream())
                .map(TopicPartitionOffset::timestamp)
                .min(Comparator.naturalOrder())
                .orElse(null);
      } else {
        result = null;
      }
    }
    return result;
  }

  void markPreCommitSent() {
    synchronized (lock) {
      this.preCommitSent = true;
      this.preCommitStartTime = System.currentTimeMillis();
    }
  }

  boolean isPreCommitSent() {
    synchronized (lock) {
      return preCommitSent;
    }
  }

  void markPreCommitComplete() {
    synchronized (lock) {
      this.preCommitComplete = true;
    }
  }

  boolean isPreCommitComplete() {
    synchronized (lock) {
      return preCommitComplete;
    }
  }

  boolean prepareForCommit() {
    synchronized (lock) {
      if (!isCommitInProgress() || commitInProgress) {
        return false;
      }
      commitInProgress = true;
      return true;
    }
  }

  void incrementRetryCount() {
    synchronized (lock) {
      retryCount++;
    }
  }

  int getRetryCount() {
    synchronized (lock) {
      return retryCount;
    }
  }

  boolean shouldRetry() {
    synchronized (lock) {
      return retryCount < MAX_COMMIT_RETRIES;
    }
  }

  void resetCommitInProgress() {
    synchronized (lock) {
      commitInProgress = false;
    }
  }

  boolean isPreCommitTimedOut() {
    if (!isCommitInProgress() || !preCommitSent) {
      return false;
    }

    if (System.currentTimeMillis() - preCommitStartTime > config.preCommitTimeoutMs()) {
      LOG.warn("PreCommit timeout reached. Commit ID: {}", currentCommitId);
      return true;
    }
    return false;
  }

  boolean isPreCommitReady(int expectedPartitionCount) {
    if (!isCommitInProgress() || !preCommitSent) {
      return false;
    }

    // Synchronize on readyBuffer during iteration to prevent ConcurrentModificationException
    int receivedPartitionCount;
    synchronized (readyBuffer) {
      receivedPartitionCount =
          readyBuffer.stream()
              .filter(payload -> payload.commitId().equals(currentCommitId))
              .mapToInt(payload -> payload.assignments().size())
              .sum();
    }

    if (receivedPartitionCount >= expectedPartitionCount) {
      LOG.info(
          "PreCommit {} ready, received responses for all {} partitions",
          currentCommitId,
          receivedPartitionCount);
      return true;
    }

    LOG.debug(
        "PreCommit {} not ready, received responses for {} of {} partitions",
        currentCommitId,
        receivedPartitionCount,
        expectedPartitionCount);

    return false;
  }

  void addPreCommitResponse(Envelope envelope) {
    preCommitBuffer.add(envelope);
    if (!isCommitInProgress()) {
      DataWritten dataWritten = (DataWritten) envelope.event().payload();
      LOG.warn(
          "Received preCommit response when no commit in progress, this can happen during recovery. Commit ID: {}",
          dataWritten.commitId());
    }
  }
}
