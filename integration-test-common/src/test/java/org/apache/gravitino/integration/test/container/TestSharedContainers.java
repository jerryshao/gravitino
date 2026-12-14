/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.integration.test.container;

import com.google.common.collect.ImmutableMap;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.Network;

public class TestSharedContainers {

  private static final Map<String, String> ENABLED =
      ImmutableMap.of(
          SharedContainers.ENABLED_ENV, "true", SharedContainers.TESTCONTAINERS_REUSE_ENV, "true");

  @Test
  void testEnabledOnlyWhenBothVariablesAreSet() {
    Assertions.assertTrue(SharedContainers.enabled(ENABLED, null));
    Assertions.assertFalse(SharedContainers.enabled(ImmutableMap.of(), null));
    Assertions.assertFalse(
        SharedContainers.enabled(ImmutableMap.of(SharedContainers.ENABLED_ENV, "true"), null));
    Assertions.assertFalse(
        SharedContainers.enabled(
            ImmutableMap.of(SharedContainers.TESTCONTAINERS_REUSE_ENV, "true"), null));
  }

  @Test
  void testDisabledWithCustomNetwork() {
    try (Network network = Network.newNetwork()) {
      // Network.newNetwork() is lazy: nothing is created until its id is requested.
      Assertions.assertFalse(SharedContainers.enabled(ENABLED, network));
    }
  }

  @Test
  void testScope() {
    Assertions.assertEquals("local", SharedContainers.scope(ImmutableMap.of()));
    Assertions.assertEquals(
        "42-1-deploy-mysql",
        SharedContainers.scope(ImmutableMap.of(SharedContainers.SCOPE_ENV, "42-1-deploy-mysql")));
  }

  @Test
  void testCreatedBeforeThisJvm() {
    long jvmStart = Instant.parse("2026-12-14T04:00:00Z").toEpochMilli();
    Assertions.assertTrue(HiveContainer.createdBefore("2026-12-14T03:59:59.123456789Z", jvmStart));
    Assertions.assertFalse(HiveContainer.createdBefore("2026-12-14T04:00:01.5Z", jvmStart));
    Assertions.assertFalse(HiveContainer.createdBefore(null, jvmStart));
  }

  @Test
  void testSkipsHiveServer2() {
    Map<String, String> skip = ImmutableMap.of(SharedContainers.SKIP_HIVESERVER2_ENV, "true");
    Assertions.assertTrue(HiveContainer.skipsHiveServer2(skip, ImmutableMap.of()));
    Assertions.assertTrue(
        HiveContainer.skipsHiveServer2(
            skip, ImmutableMap.of(HiveContainer.HIVE_RUNTIME_VERSION, HiveContainer.HIVE3)));
    Assertions.assertFalse(HiveContainer.skipsHiveServer2(ImmutableMap.of(), ImmutableMap.of()));
    Assertions.assertFalse(
        HiveContainer.skipsHiveServer2(
            skip, ImmutableMap.of(HiveContainer.ENABLE_SQL_BASE_AUTHORIZATION, "true")));
    Assertions.assertFalse(
        HiveContainer.skipsHiveServer2(
            skip, ImmutableMap.of(RangerContainer.DOCKER_ENV_RANGER_SERVER_URL, "http://ranger")));
  }
}
