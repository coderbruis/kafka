# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import json
from contextlib import ExitStack
from uuid import uuid4

from ducktape.utils.util import wait_until
from ducktape.mark import matrix
from ducktape.mark.resource import cluster
from kafkatest.services.kafka import config_property
from kafkatest.services.kafka import KafkaService, quorum
from kafkatest.services.verifiable_producer import VerifiableProducer
from kafkatest.services.console_consumer import ConsoleConsumer
from kafkatest.tests.produce_consume_validate import ProduceConsumeValidateTest
from kafkatest.utils import is_int, validate_delivery
from kafkatest.utils.remote_account import path_exists


class LogDirFailureTest(ProduceConsumeValidateTest):
    """Verify replication and continued service when a leader or follower loses one log directory.

    The consumer starts before the producer and may read records whose acknowledgments never
    reach the producer. Stopping when the consumed and acknowledged counts match could therefore
    leave some acknowledged records unread.

    After stopping the producer, we wait for the console consumer to exit on its idle timeout
    (--timeout-ms), then verify that it consumed every acknowledged record.
    """

    DISK_SIZE_MB = 64

    def __init__(self, test_context):
        """:type test_context: ducktape.tests.test.TestContext"""
        super(LogDirFailureTest, self).__init__(test_context=test_context)

        self.topic1 = "test_topic_1"
        self.topic2 = "test_topic_2"
        self.kafka = KafkaService(test_context,
                                  num_nodes=3,
                                  zk=None,
                                  topics={
                                      self.topic1: {"partitions": 1, "replication-factor": 3, "configs": {"min.insync.replicas": 1}},
                                      self.topic2: {"partitions": 1, "replication-factor": 3, "configs": {"min.insync.replicas": 2}}
                                  },
                                  server_prop_overrides=[
                                      [config_property.OFFSETS_TOPIC_NUM_PARTITIONS, "1"],
                                      [config_property.LOG_FLUSH_INTERVAL_MESSAGE, "5"],
                                      [config_property.REPLICA_HIGHWATERMARK_CHECKPOINT_INTERVAL_MS, "60000"]
                                  ])

        self.producer_throughput = 1000
        self.num_producers = 1
        self.num_consumers = 1

    def min_cluster_size(self):
        """Override this since we're adding services outside of the constructor"""
        return super(LogDirFailureTest, self).min_cluster_size() + self.num_producers * 2 + self.num_consumers * 2

    @cluster(num_nodes=10)
    @matrix(bounce_broker=[False, True], broker_type=["leader", "follower"], security_protocol=["PLAINTEXT"], metadata_quorum=[quorum.isolated_kraft])
    @matrix(bounce_broker=[False], broker_type=["leader", "follower"], security_protocol=["PLAINTEXT"],
            metadata_quorum=[quorum.isolated_kraft], disk_full=[True])
    def test_replication_with_disk_failure(self, bounce_broker, security_protocol, broker_type, metadata_quorum, disk_full=False):
        """Verify delivery and continued service when a replica's log directory becomes read-only or full."""
        self.kafka.security_protocol = security_protocol
        self.kafka.interbroker_security_protocol = security_protocol
        if self.kafka.quorum_info.using_kraft:
            controller_quorum = self.kafka.controller_quorum
            controller_quorum.controller_security_protocol = security_protocol
            controller_quorum.intercontroller_security_protocol = security_protocol
        with ExitStack() as cleanup:
            log_dir = KafkaService.DATA_LOG_DIR_2
            if disk_full:
                # Exercise ENOSPC on log append. Writing a new mmap index page on a full tmpfs can cause SIGBUS.
                self.kafka.topics[self.topic2]["configs"]["index.interval.bytes"] = self.DISK_SIZE_MB * 1024 * 1024
                # The leader is only known after startup. Give each broker a separate, bounded second disk
                # outside PERSISTENT_ROOT, which KafkaService cleans before formatting the log directories.
                log_dir = f"/mnt/kafka-full-disk-{uuid4().hex}"
                for node in self.kafka.nodes:
                    node.account.ssh(f"mkdir {log_dir}")
                    cleanup.push(self._cleanup(node.account.ssh, f"rmdir {log_dir}"))
                    node.account.ssh(f"sudo mount -t tmpfs -o size={self.DISK_SIZE_MB}m,mode=700,uid=$(id -u) tmpfs {log_dir}")
                    cleanup.push(self._cleanup(node.account.ssh, f"sudo umount {log_dir}"))
                    node.config[config_property.LOG_DIRS] = f"{KafkaService.DATA_LOG_DIR_1},{log_dir}"
                cleanup.push(self._cleanup(self.kafka.stop))
            else:
                # chmod does not affect open files, so roll quickly to force creation of a new segment.
                self.kafka.server_prop_overrides.append([config_property.LOG_ROLL_TIME_MS, "3000"])

            if broker_type == "follower" and not bounce_broker:
                # The leader can still wait for a recently caught-up follower after it leaves the ISR.
                for node in self.kafka.nodes:
                    node.config["replica.lag.time.max.ms"] = "10000"

            self.kafka.start()
            self._verify_replication(broker_type, bounce_broker, log_dir, disk_full)

    def _cleanup(self, action, *args):
        # Keep the first failure while still attempting every cleanup action.
        def run(exc_type, exc, traceback):
            try:
                action(*args)
            except Exception:
                if exc is None:
                    raise
                self.logger.exception("Failed to run %s with %s", action, args)
        return run

    def _leader_with_isr(self, expected_isr):
        leader, isr = self.kafka.leader_and_isr(self.topic2)
        if isr == expected_isr and leader in isr:
            return self.kafka.get_node(leader)
        return None

    def _select_broker(self, broker_type, broker_ids, log_dir):
        target = None

        def ready():
            nonlocal target
            leader = self._leader_with_isr(broker_ids)
            if leader is None:
                target = None
                return False

            candidates = [leader] if broker_type == "leader" else [node for node in self.kafka.nodes if node != leader]
            if target in candidates:
                return True

            # Recheck the layout on each new target, then confirm its role and ISR in the next snapshot.
            target = candidates[0]
            for path in [f"{KafkaService.DATA_LOG_DIR_1}/{self.topic1}-0", f"{log_dir}/{self.topic2}-0",
                         f"{KafkaService.DATA_LOG_DIR_1}/__consumer_offsets-0"]:
                assert path_exists(target, path), f"{path} should exist on broker {self.kafka.idx(target)}"
            return False

        wait_until(ready, timeout_sec=60,
                   err_msg=f"Expected a stable {broker_type} for {self.topic2}-0 with ISR {broker_ids}")
        return target

    def _verify_replication(self, broker_type, bounce_broker, log_dir, disk_full):
        try:
            # Initialize producer/consumer for topic2
            self.producer = VerifiableProducer(self.test_context, self.num_producers, self.kafka, self.topic2,
                                               throughput=self.producer_throughput)
            if broker_type == "follower" and not bounce_broker:
                # If all in-flight requests stall, allow a new append to advance the high watermark
                # after replica.lag.time.max.ms but before check_producing's 30-second timeout.
                self.producer.request_timeout_sec = 15
            self.consumer = ConsoleConsumer(self.test_context, self.num_consumers, self.kafka, self.topic2, group_id="test-consumer-group-1",
                                            consumer_timeout_ms=60000, message_validator=is_int)
            self.start_producer_and_consumer()

            # All three brokers host this partition. Choose the target only after all replicas are in sync.
            broker_ids = {self.kafka.idx(node) for node in self.kafka.nodes}
            broker_node = self._select_broker(broker_type, broker_ids, log_dir)
            broker_idx = self.kafka.idx(broker_node)
            expected_isr = broker_ids - {broker_idx}

            if disk_full:
                # Check the mount and bound the write even if the filesystem is unexpectedly larger.
                broker_node.account.ssh(
                    f"findmnt --mountpoint {log_dir} --types tmpfs && "
                    f"LC_ALL=C dd if=/dev/zero of={log_dir}/fill bs=1M count={self.DISK_SIZE_MB + 1} 2>&1 "
                    "| grep -F 'No space left on device'")
                wait_until(lambda: self._only_full_dir_offline(broker_node, log_dir), timeout_sec=60,
                           err_msg=f"Broker {broker_idx} did not take the full log directory {log_dir} offline")
            else:
                broker_node.account.ssh(f"chmod a-w {log_dir} -R")

            if bounce_broker:
                self.kafka.restart_node(broker_node, clean_shutdown=True)

            wait_until(lambda: self._leader_with_isr(expected_isr) is not None, timeout_sec=60,
                       err_msg=f"Expected {self.topic2}-0 to have ISR {expected_isr} and a leader in that ISR")
            assert self.kafka.alive(broker_node), f"Broker {broker_idx} should still be online"

            self.stop_producer_and_consumer()
            self.validate()

            # Shutdown all other brokers so that the broker with offline log dir is the only online broker
            other_brokers = [node for node in self.kafka.nodes if node != broker_node]
            for node in other_brokers:
                self.kafka.stop_node(node)

            # Verify the following:
            # 1) The broker with offline directory is the only in-sync broker of the partition of topic1
            # 2) Messages can still be produced and consumed from topic1
            self.producer = VerifiableProducer(self.test_context, self.num_producers, self.kafka, self.topic1,
                                               throughput=self.producer_throughput, offline_nodes=other_brokers)
            self.consumer = ConsoleConsumer(self.test_context, self.num_consumers, self.kafka, self.topic1, group_id="test-consumer-group-2",
                                            consumer_timeout_ms=90000, message_validator=is_int)
            self.consumer_start_timeout_sec = 90
            self.start_producer_and_consumer()

            assert self.kafka.isr_idx_list(self.topic1) == [broker_idx], \
                   "In-sync replicas of topic %s and partition 0 should be %s" % (self.topic1, str([broker_idx]))

            self.stop_producer_and_consumer()
            self.validate()

        except BaseException as e:
            for s in self.test_context.services:
                self.mark_for_collect(s)
            raise

    def validate(self):
        # The default data-file search does not cover the separately mounted log directory.
        acked = self.producer.acked
        consumed = self.consumer.messages_consumed[1]
        self.logger.info("Number of acked records: %d", len(acked))
        self.logger.info("Number of consumed records: %d", len(consumed))
        succeeded, error_msg = validate_delivery(acked, consumed, self.enable_idempotence)
        assert succeeded, f"{self.producer.topic}: {error_msg}"

    def _only_full_dir_offline(self, node, log_dir):
        script = self.kafka.path.script("kafka-log-dirs.sh", node)
        cmd = f"{script} --bootstrap-server {self.kafka.bootstrap_servers()} --describe --broker-list {self.kafka.idx(node)}"
        output = self.kafka.run_cli_tool(node, cmd)
        directories = json.loads(output.splitlines()[-1])["brokers"][0]["logDirs"]
        return {d["logDir"]: d["error"] for d in directories} == {
            KafkaService.DATA_LOG_DIR_1: None,
            log_dir: "org.apache.kafka.common.errors.KafkaStorageException"
        }
