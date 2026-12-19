/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hudi.utilities.testutils;

import org.apache.hudi.common.util.StringUtils;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import scala.Tuple2;

@Slf4j
public class KafkaTestUtils {
  private static final DockerImageName KAFKA_IMAGE = DockerImageName.parse("confluentinc/cp-kafka:7.7.1");
  private static final long TOPIC_METADATA_TIMEOUT_MS = 30000L;
  // One broker per JVM, shared by every test class that uses Kafka. Testcontainers removes it when the JVM exits.
  private static ConfluentKafkaContainer sharedKafkaContainer;
  private final List<String> createdTopics = new ArrayList<>();
  private ConfluentKafkaContainer kafkaContainer;

  /**
   * Starts the JVM-wide broker on first use. Later calls delete every topic left by earlier users, so each
   * caller starts from a broker with no topics.
   */
  public KafkaTestUtils setup() {
    kafkaContainer = startOrResetSharedContainer();
    return this;
  }

  private static synchronized ConfluentKafkaContainer startOrResetSharedContainer() {
    if (sharedKafkaContainer == null || !sharedKafkaContainer.isRunning()) {
      sharedKafkaContainer = new ConfluentKafkaContainer(KAFKA_IMAGE);
      sharedKafkaContainer.start();
    } else {
      deleteAllTopics(sharedKafkaContainer.getBootstrapServers());
    }
    return sharedKafkaContainer;
  }

  private static void deleteAllTopics(String bootstrapServers) {
    Properties adminProps = new Properties();
    adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    try (AdminClient adminClient = AdminClient.create(adminProps)) {
      deleteTopicsAndWait(adminClient, adminClient.listTopics().names().get());
    } catch (Exception e) {
      throw new RuntimeException("Failed to delete the Kafka topics left by earlier tests", e);
    }
  }

  /**
   * Returns once the broker no longer lists the topics. Deletion is asynchronous and the test classes sharing the
   * broker reuse topic names, so a topic created while an earlier deletion of the same name is pending can vanish.
   */
  private static void deleteTopicsAndWait(AdminClient adminClient, Collection<String> topics) throws Exception {
    if (topics.isEmpty()) {
      return;
    }
    try {
      adminClient.deleteTopics(topics).all().get();
    } catch (ExecutionException e) {
      if (!(e.getCause() instanceof UnknownTopicOrPartitionException)) {
        throw e;
      }
    }
    waitForTopics(adminClient, names -> names.stream().noneMatch(topics::contains), "deleted: " + topics);
  }

  private static void waitForTopics(AdminClient adminClient, Predicate<Set<String>> condition, String expected) throws Exception {
    long deadline = System.currentTimeMillis() + TOPIC_METADATA_TIMEOUT_MS;
    while (!condition.test(adminClient.listTopics().names().get())) {
      if (System.currentTimeMillis() > deadline) {
        throw new IllegalStateException("Kafka topics were not " + expected + " in time");
      }
      Thread.sleep(100);
    }
  }

  public String brokerAddress() {
    if (kafkaContainer == null || !kafkaContainer.isRunning()) {
      throw new IllegalStateException("Kafka container is not running. Please start the container first.");
    }
    return kafkaContainer.getBootstrapServers();
  }

  public void createTopic(String topic) {
    createTopic(topic, 1);
  }

  public void createTopic(String topic, int numPartitions) throws TopicExistsException {
    createTopic(topic, numPartitions, null);
  }

  public void createTopic(String topic, int numPartitions, Properties properties) throws TopicExistsException {
    Properties adminProps = getAdminProps();

    try (AdminClient adminClient = AdminClient.create(adminProps)) {
      createdTopics.add(topic);
      NewTopic newTopic = new NewTopic(topic, numPartitions, (short) 1);
      adminClient.createTopics(Collections.singleton(newTopic)).all().get();
      waitForTopics(adminClient, names -> names.contains(topic), "created: " + topic);
      if (properties != null) {
        adminClient.alterConfigs(
            Collections.singletonMap(new ConfigResource(ConfigResource.Type.TOPIC, topic),
                new Config(
                    properties.entrySet().stream()
                        .map(e -> new ConfigEntry(
                            e.getKey().toString(), e.getValue().toString()))
                        .collect(Collectors.toList())))
        ).all().get();
      }
    } catch (Exception e) {
      if (e.getCause() instanceof TopicExistsException) {
        throw (TopicExistsException) e.getCause();
      }
      throw new RuntimeException(e);
    }
  }

  private Properties getAdminProps() {
    Properties adminProps = new Properties();
    adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
    return adminProps;
  }

  /**
   * Deletes every record now in the first {@code numPartitions} partitions of the topic, as retention would, by
   * moving each partition's log start offset to its end offset.
   */
  public void deleteAllRecords(String topic, int numPartitions) {
    try (AdminClient adminClient = AdminClient.create(getAdminProps())) {
      Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
      for (int partition = 0; partition < numPartitions; partition++) {
        latest.put(new TopicPartition(topic, partition), OffsetSpec.latest());
      }
      Map<TopicPartition, RecordsToDelete> recordsToDelete = new HashMap<>();
      adminClient.listOffsets(latest).all().get()
          .forEach((topicPartition, offsetInfo) -> recordsToDelete.put(topicPartition, RecordsToDelete.beforeOffset(offsetInfo.offset())));
      adminClient.deleteRecords(recordsToDelete).all().get();
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  public void deleteTopics() {
    if (createdTopics.isEmpty()) {
      return;
    }
    try (AdminClient adminClient = AdminClient.create(getAdminProps())) {
      deleteTopicsAndWait(adminClient, createdTopics);
      createdTopics.clear();
    } catch (Exception e) {
      log.warn("Failed to delete topics: {}", StringUtils.join(createdTopics, ","), e);
    }
  }

  public void sendMessages(String topic, String[] messages) {
    try (KafkaProducer<String, String> producer = new KafkaProducer<>(getProducerProps())) {
      for (String message : messages) {
        producer.send(new ProducerRecord<>(topic, message));
      }
      producer.flush();
    }
  }

  public void sendMessages(String topic, Tuple2<String, String>[] keyValuePairs) {
    try (KafkaProducer<String, String> producer = new KafkaProducer<>(getProducerProps())) {
      for (Tuple2<String, String> kv : keyValuePairs) {
        producer.send(new ProducerRecord<>(topic, kv._1, kv._2));
      }
      producer.flush();
    }
  }

  private Properties getProducerProps() {
    Properties producerProps = new Properties();
    producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
    producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    return producerProps;
  }

  /**
   * Deletes the topics this instance created. The broker stays up for the next test class in this JVM.
   */
  public void teardown() {
    if (kafkaContainer != null && kafkaContainer.isRunning()) {
      deleteTopics();
    }
  }
}
