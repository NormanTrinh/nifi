/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.nifi.processors.aws.s3;

import org.apache.nifi.components.AllowableValue;
import org.apache.nifi.components.Backlog;
import org.apache.nifi.components.BacklogReportingException;
import org.apache.nifi.components.ConfigVerificationResult;
import org.apache.nifi.components.state.Scope;
import org.apache.nifi.controller.AbstractControllerService;
import org.apache.nifi.distributed.cache.client.Deserializer;
import org.apache.nifi.distributed.cache.client.DistributedMapCacheClient;
import org.apache.nifi.distributed.cache.client.Serializer;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.migration.ProxyServiceMigration;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.VerifiableProcessor;
import org.apache.nifi.processor.exception.FlowFileAccessException;
import org.apache.nifi.processor.util.list.ListedEntity;
import org.apache.nifi.processor.util.list.ListedEntityTracker;
import org.apache.nifi.processors.aws.AbstractAwsProcessor;
import org.apache.nifi.processors.aws.ObsoleteAbstractAwsProcessorProperties;
import org.apache.nifi.processors.aws.region.RegionUtil;
import org.apache.nifi.processors.aws.testutil.AuthUtils;
import org.apache.nifi.reporting.InitializationException;
import org.apache.nifi.serialization.RecordSetWriter;
import org.apache.nifi.serialization.RecordSetWriterFactory;
import org.apache.nifi.serialization.WriteResult;
import org.apache.nifi.serialization.record.MockRecordWriter;
import org.apache.nifi.serialization.record.Record;
import org.apache.nifi.state.MockStateManager;
import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.PropertyMigrationResult;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsRequest;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.ObjectVersion;
import software.amazon.awssdk.services.s3.model.RequestPayer;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Calendar;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TestListS3 {

    private static final long TEST_TIMESTAMP = 1234567890;

    private TestRunner runner;
    private ListS3 listS3;
    private S3Client mockS3Client;
    private MockStateManager mockStateManager;
    private DistributedMapCacheClient mockCache;

    @BeforeEach
    public void setUp() {
        mockS3Client = mock(S3Client.class);
        listS3 = new ListS3() {
            @Override
            protected S3Client getClient(final ProcessContext context, final Map<String, String> attributes) {
                return mockS3Client;
            }

            @Override
            protected S3Client createClient(final ProcessContext context, final Map<String, String> attributes) {
                return mockS3Client;
            }
        };
        runner = TestRunners.newTestRunner(listS3);
        mockStateManager = runner.getStateManager();
        mockCache = mock(DistributedMapCacheClient.class);
        AuthUtils.enableAccessKey(runner, "accessKeyId", "secretKey");
    }

    @Test
    public void testList() {
        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");

        Instant lastModified = Instant.now();
        S3Object s3Object1 = S3Object.builder()
                .key("a")
                .lastModified(lastModified)
                .build();
        S3Object s3Object2 = S3Object.builder()
                .key("b/c")
                .lastModified(lastModified)
                .build();
        S3Object s3Object3 = S3Object.builder()
                .key("d/e")
                .lastModified(lastModified)
                .build();
        ListObjectsResponse response = ListObjectsResponse.builder()
                .contents(s3Object1, s3Object2, s3Object3)
                .isTruncated(false)
                .build();
        when(mockS3Client.listObjects(any(ListObjectsRequest.class))).thenReturn(response);

        runner.run();

        ArgumentCaptor<ListObjectsRequest> captureRequest = ArgumentCaptor.forClass(ListObjectsRequest.class);
        verify(mockS3Client, Mockito.times(1)).listObjects(captureRequest.capture());
        ListObjectsRequest request = captureRequest.getValue();
        assertEquals("test-bucket", request.bucket());
        assertNull(request.requestPayer());
        verify(mockS3Client, Mockito.never()).listObjectVersions(any(ListObjectVersionsRequest.class));

        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 3);
        List<MockFlowFile> flowFiles = runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS);
        MockFlowFile ff0 = flowFiles.get(0);
        ff0.assertAttributeEquals("filename", "a");
        ff0.assertAttributeEquals("s3.bucket", "test-bucket");
        ff0.assertAttributeEquals("s3.region", "eu-west-1");
        String lastModifiedTimestamp = String.valueOf(lastModified.toEpochMilli());
        ff0.assertAttributeEquals("s3.lastModified", lastModifiedTimestamp);
        flowFiles.get(1).assertAttributeEquals("filename", "b/c");
        flowFiles.get(2).assertAttributeEquals("filename", "d/e");
        runner.getStateManager().assertStateEquals(ListS3.CURRENT_TIMESTAMP, lastModifiedTimestamp, Scope.CLUSTER);

        final List<ConfigVerificationResult> results = ((VerifiableProcessor) runner.getProcessor())
                .verify(runner.getProcessContext(), runner.getLogger(), Collections.emptyMap());
        assertEquals(ConfigVerificationResult.Outcome.SUCCESSFUL, results.get(0).getOutcome());
        assertEquals(ConfigVerificationResult.Outcome.SUCCESSFUL, results.get(1).getOutcome());
        assertTrue(results.get(1).getExplanation().contains("finding 3 total object(s)"));
    }

    @Test
    public void testListWithRecords() throws InitializationException {
        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");

        final MockRecordWriter recordWriter = new MockRecordWriter(null, false);
        runner.addControllerService("record-writer", recordWriter);
        runner.enableControllerService(recordWriter);
        runner.setProperty(ListS3.RECORD_WRITER, "record-writer");

        Instant lastModified = Instant.now();
        S3Object s3Object1 = S3Object.builder()
                .key("a")
                .lastModified(lastModified)
                .size(0L)
                .build();
        S3Object s3Object2 = S3Object.builder()
                .key("b/c")
                .lastModified(lastModified)
                .size(0L)
                .build();
        S3Object s3Object3 = S3Object.builder()
                .key("d/e")
                .lastModified(lastModified)
                .size(0L)
                .build();
        ListObjectsResponse response = ListObjectsResponse.builder()
                .contents(s3Object1, s3Object2, s3Object3)
                .isTruncated(false)
                .build();
        when(mockS3Client.listObjects(any(ListObjectsRequest.class))).thenReturn(response);

        runner.run();

        ArgumentCaptor<ListObjectsRequest> captureRequest = ArgumentCaptor.forClass(ListObjectsRequest.class);
        verify(mockS3Client, Mockito.times(1)).listObjects(captureRequest.capture());
        ListObjectsRequest request = captureRequest.getValue();
        assertEquals("test-bucket", request.bucket());
        assertNull(request.requestPayer());
        verify(mockS3Client, Mockito.never()).listObjectVersions(any(ListObjectVersionsRequest.class));

        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 1);

        final MockFlowFile flowFile = runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS).get(0);
        flowFile.assertAttributeEquals("record.count", "3");
        flowFile.assertAttributeEquals("s3.region", "eu-west-1");
        flowFile.assertContentEquals("a,test-bucket,,," + lastModified.toEpochMilli() + ",0,,true,,,\n"
            + "b/c,test-bucket,,," + lastModified.toEpochMilli() + ",0,,true,,,\n"
            + "d/e,test-bucket,,," + lastModified.toEpochMilli() + ",0,,true,,,\n");
    }

    @Test
    public void testListWithRequesterPays() {
        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.REQUESTER_PAYS, "true");

        Instant lastModified = Instant.now();
        S3Object s3Object1 = S3Object.builder()
                .key("a")
                .lastModified(lastModified)
                .build();
        S3Object s3Object2 = S3Object.builder()
                .key("b/c")
                .lastModified(lastModified)
                .build();
        S3Object s3Object3 = S3Object.builder()
                .key("d/e")
                .lastModified(lastModified)
                .build();
        ListObjectsResponse response = ListObjectsResponse.builder()
                .contents(s3Object1, s3Object2, s3Object3)
                .isTruncated(false)
                .build();
        when(mockS3Client.listObjects(any(ListObjectsRequest.class))).thenReturn(response);

        runner.run();

        ArgumentCaptor<ListObjectsRequest> captureRequest = ArgumentCaptor.forClass(ListObjectsRequest.class);
        verify(mockS3Client, Mockito.times(1)).listObjects(captureRequest.capture());
        ListObjectsRequest request = captureRequest.getValue();
        assertEquals("test-bucket", request.bucket());
        assertEquals(RequestPayer.REQUESTER, request.requestPayer());
        verify(mockS3Client, Mockito.never()).listObjectVersions(any(ListObjectVersionsRequest.class));

        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 3);
        List<MockFlowFile> flowFiles = runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS);
        MockFlowFile ff0 = flowFiles.get(0);
        ff0.assertAttributeEquals("filename", "a");
        ff0.assertAttributeEquals("s3.bucket", "test-bucket");
        String lastModifiedTimestamp = String.valueOf(lastModified.toEpochMilli());
        ff0.assertAttributeEquals("s3.lastModified", lastModifiedTimestamp);
        flowFiles.get(1).assertAttributeEquals("filename", "b/c");
        flowFiles.get(2).assertAttributeEquals("filename", "d/e");
        runner.getStateManager().assertStateEquals(ListS3.CURRENT_TIMESTAMP, lastModifiedTimestamp, Scope.CLUSTER);
    }

    @Test
    public void testListWithRequesterPays_invalid() {
        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.USE_VERSIONS, "true"); // requester pays cannot be used with versions
        runner.setProperty(ListS3.REQUESTER_PAYS, "true");

        runner.assertNotValid();
    }

    @Test
    public void testListVersion2() {
        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.LIST_TYPE, "2");

        Instant lastModified = Instant.now();
        S3Object s3Object1 = S3Object.builder()
                .key("a")
                .lastModified(lastModified)
                .build();
        S3Object s3Object2 = S3Object.builder()
                .key("b/c")
                .lastModified(lastModified)
                .build();
        S3Object s3Object3 = S3Object.builder()
                .key("d/e")
                .lastModified(lastModified)
                .build();
        ListObjectsV2Response response = ListObjectsV2Response.builder()
                .contents(s3Object1, s3Object2, s3Object3)
                .isTruncated(false)
                .build();
        when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class))).thenReturn(response);

        runner.run();

        ArgumentCaptor<ListObjectsV2Request> captureRequest = ArgumentCaptor.forClass(ListObjectsV2Request.class);
        verify(mockS3Client, Mockito.times(1)).listObjectsV2(captureRequest.capture());
        ListObjectsV2Request request = captureRequest.getValue();
        assertEquals("test-bucket", request.bucket());
        assertNull(request.requestPayer());
        verify(mockS3Client, Mockito.never()).listObjectVersions(any(ListObjectVersionsRequest.class));

        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 3);
        List<MockFlowFile> flowFiles = runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS);
        MockFlowFile ff0 = flowFiles.get(0);
        ff0.assertAttributeEquals("filename", "a");
        ff0.assertAttributeEquals("s3.bucket", "test-bucket");
        String lastModifiedTimestamp = String.valueOf(lastModified.toEpochMilli());
        ff0.assertAttributeEquals("s3.lastModified", lastModifiedTimestamp);
        flowFiles.get(1).assertAttributeEquals("filename", "b/c");
        flowFiles.get(2).assertAttributeEquals("filename", "d/e");
        runner.getStateManager().assertStateEquals(ListS3.CURRENT_TIMESTAMP, lastModifiedTimestamp, Scope.CLUSTER);
    }

    @Test
    public void testListVersion2WithRequesterPays() {
        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.REQUESTER_PAYS, "true");
        runner.setProperty(ListS3.LIST_TYPE, "2");

        Instant lastModified = Instant.now();

        S3Object s3Object1 = S3Object.builder()
                .key("a")
                .lastModified(lastModified)
                .build();
        S3Object s3Object2 = S3Object.builder()
                .key("b/c")
                .lastModified(lastModified)
                .build();
        S3Object s3Object3 = S3Object.builder()
                .key("d/e")
                .lastModified(lastModified)
                .build();
        ListObjectsV2Response response = ListObjectsV2Response.builder()
                .contents(s3Object1, s3Object2, s3Object3)
                .isTruncated(false)
                .build();
        when(mockS3Client.listObjectsV2(any(ListObjectsV2Request.class))).thenReturn(response);

        runner.run();

        ArgumentCaptor<ListObjectsV2Request> captureRequest = ArgumentCaptor.forClass(ListObjectsV2Request.class);
        verify(mockS3Client, Mockito.times(1)).listObjectsV2(captureRequest.capture());
        ListObjectsV2Request request = captureRequest.getValue();
        assertEquals("test-bucket", request.bucket());
        assertEquals(RequestPayer.REQUESTER, request.requestPayer());
        verify(mockS3Client, Mockito.never()).listObjectVersions(any(ListObjectVersionsRequest.class));

        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 3);
        List<MockFlowFile> flowFiles = runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS);
        MockFlowFile ff0 = flowFiles.get(0);
        ff0.assertAttributeEquals("filename", "a");
        ff0.assertAttributeEquals("s3.bucket", "test-bucket");
        String lastModifiedTimestamp = String.valueOf(lastModified.toEpochMilli());
        ff0.assertAttributeEquals("s3.lastModified", lastModifiedTimestamp);
        flowFiles.get(1).assertAttributeEquals("filename", "b/c");
        flowFiles.get(2).assertAttributeEquals("filename", "d/e");
        runner.getStateManager().assertStateEquals(ListS3.CURRENT_TIMESTAMP, lastModifiedTimestamp, Scope.CLUSTER);
    }

    @Test
    public void testListVersions() {
        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.USE_VERSIONS, "true");

        Instant lastModified = Instant.now();
        ObjectVersion objectVersion1 = ObjectVersion.builder()
                .key("test-key")
                .versionId("1")
                .lastModified(lastModified)
                .build();
        ObjectVersion objectVersion2 = ObjectVersion.builder()
                .key("test-key")
                .versionId("2")
                .lastModified(lastModified)
                .build();
        ListObjectVersionsResponse response = ListObjectVersionsResponse.builder()
                .versions(objectVersion1, objectVersion2)
                .isTruncated(false)
                .build();
        when(mockS3Client.listObjectVersions(any(ListObjectVersionsRequest.class))).thenReturn(response);

        runner.run();

        ArgumentCaptor<ListObjectVersionsRequest> captureRequest = ArgumentCaptor.forClass(ListObjectVersionsRequest.class);
        verify(mockS3Client, Mockito.times(1)).listObjectVersions(captureRequest.capture());
        ListObjectVersionsRequest request = captureRequest.getValue();
        assertEquals("test-bucket", request.bucket());
        verify(mockS3Client, Mockito.never()).listObjects(any(ListObjectsRequest.class));

        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 2);
        List<MockFlowFile> flowFiles = runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS);
        MockFlowFile ff0 = flowFiles.get(0);
        ff0.assertAttributeEquals("filename", "test-key");
        ff0.assertAttributeEquals("s3.bucket", "test-bucket");
        ff0.assertAttributeEquals("s3.lastModified", String.valueOf(lastModified.toEpochMilli()));
        ff0.assertAttributeEquals("s3.version", "1");
        MockFlowFile ff1 = flowFiles.get(1);
        ff1.assertAttributeEquals("filename", "test-key");
        ff1.assertAttributeEquals("s3.bucket", "test-bucket");
        ff1.assertAttributeEquals("s3.lastModified", String.valueOf(lastModified.toEpochMilli()));
        ff1.assertAttributeEquals("s3.version", "2");
    }

    @Test
    public void testBacklogWithUseVersionsEnumeratesAllObjectVersions() throws BacklogReportingException {
        // When Use Versions=true, backlog reporting must follow the processor's configured listing
        // mode and enumerate via ListObjectVersions so that non-current versions are included in
        // the count. Going through ListObjectsV2 in this configuration would under-report the
        // backlog because non-current versions, which the processor itself can still emit, would
        // not be visible.
        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.LISTING_STRATEGY, ListS3.BY_TIMESTAMPS.getValue());
        runner.setProperty(ListS3.USE_VERSIONS, "true");

        final Instant lastModified = Instant.now().minus(1, ChronoUnit.HOURS);
        final ObjectVersion currentVersion = ObjectVersion.builder()
                .key("versioned-key")
                .versionId("v2")
                .lastModified(lastModified)
                .size(10L)
                .isLatest(true)
                .build();
        final ObjectVersion priorVersion = ObjectVersion.builder()
                .key("versioned-key")
                .versionId("v1")
                .lastModified(lastModified.minus(1, ChronoUnit.HOURS))
                .size(20L)
                .isLatest(false)
                .build();
        final ListObjectVersionsResponse response = ListObjectVersionsResponse.builder()
                .versions(currentVersion, priorVersion)
                .isTruncated(false)
                .build();
        when(mockS3Client.listObjectVersions(any(ListObjectVersionsRequest.class))).thenReturn(response);

        final Optional<Backlog> reported = listS3.getBacklog(runner.getProcessContext());

        assertTrue(reported.isPresent());
        final Backlog backlog = reported.get();
        assertEquals(Backlog.Precision.EXACT, backlog.getPrecision());
        assertTrue(backlog.getFlowFileCount().isPresent());
        assertEquals(2L, backlog.getFlowFileCount().getAsLong());

        verify(mockS3Client, Mockito.atLeastOnce()).listObjectVersions(any(ListObjectVersionsRequest.class));
        verify(mockS3Client, Mockito.never()).listObjectsV2(any(ListObjectsV2Request.class));
        verify(mockS3Client, Mockito.never()).listObjects(any(ListObjectsRequest.class));
    }

    @Test
    public void testBacklogWithListType1EnumeratesWithListObjects() throws BacklogReportingException {
        // List Type=1 selects the legacy ListObjects API. Backlog reporting must follow that mode
        // rather than always going through ListObjectsV2, so that what is counted matches what the
        // processor would actually emit.
        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.LISTING_STRATEGY, ListS3.BY_TIMESTAMPS.getValue());
        runner.setProperty(ListS3.LIST_TYPE, "1");

        final Instant lastModified = Instant.now().minus(1, ChronoUnit.HOURS);
        final S3Object first = S3Object.builder().key("a").lastModified(lastModified).size(5L).build();
        final S3Object second = S3Object.builder().key("b").lastModified(lastModified).size(7L).build();
        final ListObjectsResponse response = ListObjectsResponse.builder()
                .contents(first, second)
                .isTruncated(false)
                .build();
        when(mockS3Client.listObjects(any(ListObjectsRequest.class))).thenReturn(response);

        final Optional<Backlog> reported = listS3.getBacklog(runner.getProcessContext());

        assertTrue(reported.isPresent());
        final Backlog backlog = reported.get();
        assertEquals(Backlog.Precision.EXACT, backlog.getPrecision());
        assertTrue(backlog.getFlowFileCount().isPresent());
        assertEquals(2L, backlog.getFlowFileCount().getAsLong());

        verify(mockS3Client, Mockito.atLeastOnce()).listObjects(any(ListObjectsRequest.class));
        verify(mockS3Client, Mockito.never()).listObjectsV2(any(ListObjectsV2Request.class));
        verify(mockS3Client, Mockito.never()).listObjectVersions(any(ListObjectVersionsRequest.class));
    }

    @Test
    public void testEntityTrackingBacklogCountsOverwrittenObject() throws Exception {
        final String serviceId = "DistributedMapCacheClient";
        when(mockCache.getIdentifier()).thenReturn(serviceId);
        runner.addControllerService(serviceId, mockCache);
        runner.enableControllerService(mockCache);

        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.LISTING_STRATEGY, ListS3.BY_ENTITIES);
        runner.setProperty(ListS3.LIST_TYPE, "1");
        runner.setProperty(ListS3.TRACKING_STATE_CACHE, serviceId);

        final Instant baseTime = Instant.now();
        final S3Object original = S3Object.builder()
                .key("overwritten-key")
                .lastModified(baseTime.minus(5, ChronoUnit.MINUTES))
                .size(10L)
                .build();
        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(ListObjectsResponse.builder().contents(original).isTruncated(false).build());

        // Populate the entity tracker with the original object by exercising the normal listing path.
        // stopOnFinish is false so the tracker's in-memory listed-entity state remains available to getBacklog.
        runner.run(1, false, true);
        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 1);

        // The tracked object has not changed, so it is not part of the backlog.
        final Optional<Backlog> caughtUp = listS3.getBacklog(runner.getProcessContext());
        assertTrue(caughtUp.isPresent());
        assertTrue(caughtUp.get().getFlowFileCount().isPresent());
        assertEquals(0L, caughtUp.get().getFlowFileCount().getAsLong());

        // The same key is overwritten in place with a newer timestamp and a different size. The running
        // processor's ListedEntityTracker would re-list and re-emit it, so backlog must count it even
        // though the identifier was already tracked.
        final S3Object overwritten = S3Object.builder()
                .key("overwritten-key")
                .lastModified(baseTime.minus(1, ChronoUnit.MINUTES))
                .size(20L)
                .build();
        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(ListObjectsResponse.builder().contents(overwritten).isTruncated(false).build());

        final Optional<Backlog> reported = listS3.getBacklog(runner.getProcessContext());
        assertTrue(reported.isPresent());
        assertTrue(reported.get().getFlowFileCount().isPresent());
        assertEquals(1L, reported.get().getFlowFileCount().getAsLong());
    }

    @Test
    public void testGetBacklogWrapsClientCreationFailure() {
        final RuntimeException clientFailure = new RuntimeException("credentials provider failed");
        final ListS3 failingListS3 = new ListS3() {
            @Override
            protected S3Client getClient(final ProcessContext context, final Map<String, String> attributes) {
                throw clientFailure;
            }

            @Override
            protected S3Client createClient(final ProcessContext context, final Map<String, String> attributes) {
                throw clientFailure;
            }
        };
        final TestRunner failingRunner = TestRunners.newTestRunner(failingListS3);
        AuthUtils.enableAccessKey(failingRunner, "accessKeyId", "secretKey");
        failingRunner.setProperty(RegionUtil.REGION, "eu-west-1");
        failingRunner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        failingRunner.setProperty(ListS3.LISTING_STRATEGY, ListS3.BY_TIMESTAMPS.getValue());

        final BacklogReportingException thrown = assertThrows(BacklogReportingException.class,
                () -> failingListS3.getBacklog(failingRunner.getProcessContext()));
        assertSame(clientFailure, thrown.getCause());
    }

    @Test
    public void testBacklogCountsAllPagesWhenListingPaginates() throws BacklogReportingException {
        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.LISTING_STRATEGY, ListS3.BY_TIMESTAMPS.getValue());
        runner.setProperty(ListS3.LIST_TYPE, "1");

        final ListObjectsResponse firstPage = buildListObjectsResponse(List.of("key-0001", "key-0002", "key-0003"), true, null);
        final ListObjectsResponse secondPage = buildListObjectsResponse(List.of("key-0004", "key-0005"), false, null);
        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(firstPage)
                .thenReturn(secondPage);

        final Optional<Backlog> reported = listS3.getBacklog(runner.getProcessContext());

        assertTrue(reported.isPresent());
        assertTrue(reported.get().getFlowFileCount().isPresent());
        assertEquals(5L, reported.get().getFlowFileCount().getAsLong());
        verify(mockS3Client, Mockito.times(2)).listObjects(any(ListObjectsRequest.class));
    }

    @Test
    public void testBacklogSkipsAgeFilteringBeforeOnScheduled() throws BacklogReportingException {
        // getBacklog can be invoked before the processor has ever been scheduled, for example from the
        // UI while the processor is stopped. The minimum and maximum object-age thresholds are resolved
        // in @OnScheduled, so before the processor is scheduled they are unset and age filtering does not
        // run: every listed object is counted regardless of the configured age thresholds.
        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.LISTING_STRATEGY, ListS3.BY_TIMESTAMPS.getValue());
        runner.setProperty(ListS3.LIST_TYPE, "1");
        runner.setProperty(ListS3.MIN_AGE, "1 hour");
        runner.setProperty(ListS3.MAX_AGE, "2 hours");

        // The "young" object is newer than the one-hour minimum age and the "old" object is older than
        // the two-hour maximum age, so both would be excluded if the age filter were applied.
        final Instant now = Instant.now();
        final S3Object young = S3Object.builder().key("young").lastModified(now).size(1L).build();
        final S3Object old = S3Object.builder().key("old").lastModified(now.minus(3, ChronoUnit.HOURS)).size(1L).build();
        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(ListObjectsResponse.builder().contents(young, old).isTruncated(false).build());

        final Optional<Backlog> reported = listS3.getBacklog(runner.getProcessContext());

        assertTrue(reported.isPresent());
        assertTrue(reported.get().getFlowFileCount().isPresent());
        assertEquals(2L, reported.get().getFlowFileCount().getAsLong());
    }

    @Test
    public void testListObjectsNothingNew() throws IOException {
        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");

        Calendar calendar = Calendar.getInstance();
        calendar.set(2017, Calendar.JUNE, 2);
        Instant objectLastModified = calendar.toInstant();
        long stateCurrentTimestamp = objectLastModified.toEpochMilli();

        Map<String, String> state = new HashMap<>();
        state.put(ListS3.CURRENT_TIMESTAMP, String.valueOf(stateCurrentTimestamp));
        state.put(ListS3.CURRENT_KEY_PREFIX + "0", "test-key");
        MockStateManager mockStateManager = runner.getStateManager();
        mockStateManager.setState(state, Scope.CLUSTER);

        S3Object s3Object = S3Object.builder()
                .key("test-key")
                .lastModified(objectLastModified)
                .build();
        ListObjectsResponse response = ListObjectsResponse.builder()
                .contents(s3Object)
                .build();
        when(mockS3Client.listObjects(any(ListObjectsRequest.class))).thenReturn(response);

        runner.run();

        ArgumentCaptor<ListObjectsRequest> captureRequest = ArgumentCaptor.forClass(ListObjectsRequest.class);
        verify(mockS3Client, Mockito.times(1)).listObjects(captureRequest.capture());
        ListObjectsRequest request = captureRequest.getValue();
        assertEquals("test-bucket", request.bucket());
        verify(mockS3Client, Mockito.never()).listObjectVersions(any(ListObjectVersionsRequest.class));

        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 0);
    }

    @Test
    public void testListIgnoreByMinAge() throws IOException {
        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.MIN_AGE, "30 sec");

        Instant lastModifiedNow = Instant.now();
        Instant lastModifiedMinus1Hour = lastModifiedNow.minus(1, ChronoUnit.HOURS);
        Instant lastModifiedMinus3Hour = lastModifiedNow.minus(3, ChronoUnit.HOURS);
        S3Object s3Object1 = S3Object.builder()
                .key("minus-3hour")
                .lastModified(lastModifiedMinus3Hour)
                .build();
        S3Object s3Object2 = S3Object.builder()
                .key("minus-1hour")
                .lastModified(lastModifiedMinus1Hour)
                .build();
        S3Object s3Object3 = S3Object.builder()
                .key("now")
                .lastModified(lastModifiedNow)
                .build();
        ListObjectsResponse response = ListObjectsResponse.builder()
                .contents(s3Object1, s3Object2, s3Object3)
                .isTruncated(false)
                .build();
        when(mockS3Client.listObjects(any(ListObjectsRequest.class))).thenReturn(response);

        Map<String, String> stateMap = new HashMap<>();
        String previousTimestamp = String.valueOf(lastModifiedMinus3Hour.toEpochMilli());
        stateMap.put(ListS3.CURRENT_TIMESTAMP, previousTimestamp);
        stateMap.put(ListS3.CURRENT_KEY_PREFIX + "0", "minus-3hour");
        runner.getStateManager().setState(stateMap, Scope.CLUSTER);

        runner.run();

        ArgumentCaptor<ListObjectsRequest> captureRequest = ArgumentCaptor.forClass(ListObjectsRequest.class);
        verify(mockS3Client, Mockito.times(1)).listObjects(captureRequest.capture());
        ListObjectsRequest request = captureRequest.getValue();
        assertEquals("test-bucket", request.bucket());
        verify(mockS3Client, Mockito.never()).listObjectVersions(any(ListObjectVersionsRequest.class));

        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 1);
        List<MockFlowFile> flowFiles = runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS);
        MockFlowFile ff0 = flowFiles.get(0);
        ff0.assertAttributeEquals("filename", "minus-1hour");
        ff0.assertAttributeEquals("s3.bucket", "test-bucket");
        String lastModifiedTimestamp = String.valueOf(lastModifiedMinus1Hour.toEpochMilli());
        ff0.assertAttributeEquals("s3.lastModified", lastModifiedTimestamp);
        runner.getStateManager().assertStateEquals(ListS3.CURRENT_TIMESTAMP, lastModifiedTimestamp, Scope.CLUSTER);
    }

    @Test
    public void testListIgnoreByMaxAge() throws IOException {
        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.MAX_AGE, "30 sec");
        Instant lastModifiedNow = Instant.now();
        Instant lastModifiedMinus1Hour = lastModifiedNow.minus(1, ChronoUnit.HOURS);
        Instant lastModifiedMinus3Hour = lastModifiedNow.minus(3, ChronoUnit.HOURS);
        S3Object s3Object1 = S3Object.builder()
                .key("minus-3hour")
                .lastModified(lastModifiedMinus3Hour)
                .build();
        S3Object s3Object2 = S3Object.builder()
                .key("minus-1hour")
                .lastModified(lastModifiedMinus1Hour)
                .build();
        S3Object s3Object3 = S3Object.builder()
                .key("now")
                .lastModified(lastModifiedNow)
                .build();
        ListObjectsResponse response = ListObjectsResponse.builder()
                .contents(s3Object1, s3Object2, s3Object3)
                .isTruncated(false)
                .build();
        when(mockS3Client.listObjects(any(ListObjectsRequest.class))).thenReturn(response);

        Map<String, String> stateMap = new HashMap<>();
        String previousTimestamp = String.valueOf(lastModifiedMinus3Hour.toEpochMilli());
        stateMap.put(ListS3.CURRENT_TIMESTAMP, previousTimestamp);
        stateMap.put(ListS3.CURRENT_KEY_PREFIX + "0", "minus-3hour");
        runner.getStateManager().setState(stateMap, Scope.CLUSTER);
        runner.run();
        ArgumentCaptor<ListObjectsRequest> captureRequest = ArgumentCaptor.forClass(ListObjectsRequest.class);
        verify(mockS3Client, Mockito.times(1)).listObjects(captureRequest.capture());
        ListObjectsRequest request = captureRequest.getValue();
        assertEquals("test-bucket", request.bucket());
        verify(mockS3Client, Mockito.never()).listObjectVersions(any(ListObjectVersionsRequest.class));

        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 1);
        List<MockFlowFile> flowFiles = runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS);
        MockFlowFile ff0 = flowFiles.get(0);
        ff0.assertAttributeEquals("filename", "now");
        ff0.assertAttributeEquals("s3.bucket", "test-bucket");
        String lastModifiedTimestamp = String.valueOf(lastModifiedNow.toEpochMilli());
        ff0.assertAttributeEquals("s3.lastModified", lastModifiedTimestamp);
        runner.getStateManager().assertStateEquals(ListS3.CURRENT_TIMESTAMP, lastModifiedTimestamp, Scope.CLUSTER);
    }

    @Test
    public void testWriteObjectTags() {
        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.WRITE_OBJECT_TAGS, "true");

        Instant lastModified = Instant.now();
        S3Object s3Object = S3Object.builder()
                .key("a")
                .lastModified(lastModified)
                .build();
        ListObjectsResponse response = ListObjectsResponse.builder()
                .contents(s3Object)
                .build();
        when(mockS3Client.listObjects(any(ListObjectsRequest.class))).thenReturn(response);

        runner.run();

        ArgumentCaptor<GetObjectTaggingRequest> captureRequest = ArgumentCaptor.forClass(GetObjectTaggingRequest.class);
        verify(mockS3Client, Mockito.times(1)).getObjectTagging(captureRequest.capture());
        GetObjectTaggingRequest request = captureRequest.getValue();

        assertEquals("test-bucket", request.bucket());
        assertEquals("a", request.key());
        verify(mockS3Client, Mockito.never()).listObjectVersions(any(ListObjectVersionsRequest.class));
    }

    @Test
    public void testWriteUserMetadata() {
        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.WRITE_USER_METADATA, "true");

        Instant lastModified = Instant.now();
        S3Object s3Object = S3Object.builder()
                .key("a")
                .lastModified(lastModified)
                .build();
        ListObjectsResponse response = ListObjectsResponse.builder()
                .contents(s3Object)
                .build();
        when(mockS3Client.listObjects(any(ListObjectsRequest.class))).thenReturn(response);

        runner.run();

        ArgumentCaptor<HeadObjectRequest> captureRequest = ArgumentCaptor.forClass(HeadObjectRequest.class);
        verify(mockS3Client, Mockito.times(1)).headObject(captureRequest.capture());
        HeadObjectRequest request = captureRequest.getValue();

        assertEquals("test-bucket", request.bucket());
        assertEquals("a", request.key());

        verify(mockS3Client, Mockito.never()).listObjectVersions(any(ListObjectVersionsRequest.class));
    }

    @Test
    public void testNoTrackingList() {
        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.LISTING_STRATEGY, ListS3.NO_TRACKING);

        Instant lastModified = Instant.now();
        S3Object s3Object1 = S3Object.builder()
                .key("a")
                .lastModified(lastModified)
                .build();
        S3Object s3Object2 = S3Object.builder()
                .key("b/c")
                .lastModified(lastModified)
                .build();
        S3Object s3Object3 = S3Object.builder()
                .key("d/e")
                .lastModified(lastModified)
                .build();
        ListObjectsResponse response = ListObjectsResponse.builder()
                .contents(s3Object1, s3Object2, s3Object3)
                .isTruncated(false)
                .build();
        when(mockS3Client.listObjects(any(ListObjectsRequest.class))).thenReturn(response);

        runner.run();

        ArgumentCaptor<ListObjectsRequest> captureRequest = ArgumentCaptor.forClass(ListObjectsRequest.class);
        verify(mockS3Client, Mockito.times(1)).listObjects(captureRequest.capture());
        ListObjectsRequest request = captureRequest.getValue();
        assertEquals("test-bucket", request.bucket());
        assertNull(request.requestPayer());
        verify(mockS3Client, Mockito.never()).listObjectVersions(any(ListObjectVersionsRequest.class));

        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 3);
        List<MockFlowFile> flowFiles = runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS);
        MockFlowFile ff0 = flowFiles.get(0);
        ff0.assertAttributeEquals("filename", "a");
        ff0.assertAttributeEquals("s3.bucket", "test-bucket");
        ff0.assertAttributeEquals("s3.region", "eu-west-1");
        String lastModifiedTimestamp = String.valueOf(lastModified.toEpochMilli());
        ff0.assertAttributeEquals("s3.lastModified", lastModifiedTimestamp);
        flowFiles.get(1).assertAttributeEquals("filename", "b/c");
        flowFiles.get(2).assertAttributeEquals("filename", "d/e");

        final List<ConfigVerificationResult> results = ((VerifiableProcessor) runner.getProcessor())
                .verify(runner.getProcessContext(), runner.getLogger(), Collections.emptyMap());
        assertEquals(ConfigVerificationResult.Outcome.SUCCESSFUL, results.get(0).getOutcome());
        assertEquals(ConfigVerificationResult.Outcome.SUCCESSFUL, results.get(1).getOutcome());
        assertTrue(results.get(1).getExplanation().contains("finding 3"));

        runner.clearTransferState();

        runner.run();

        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 3);
        runner.getStateManager().assertStateEquals(ListS3.CURRENT_TIMESTAMP, null, Scope.CLUSTER);
    }

    @Test
    void testResetTimestampTrackingWhenBucketModified() throws Exception {
        setUpResetTrackingTest(ListS3.BY_TIMESTAMPS);

        assertFalse(listS3.isResetTracking());

        runner.run();

        assertEquals(TEST_TIMESTAMP, listS3.getListingSnapshot().getTimestamp());

        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "otherBucket");

        assertTrue(listS3.isResetTracking());

        runner.run();

        assertEquals(0, listS3.getListingSnapshot().getTimestamp());
        mockStateManager.assertStateEquals(ListS3.CURRENT_TIMESTAMP, "0", Scope.CLUSTER);

        assertFalse(listS3.isResetTracking());
    }
    @Test
    void testResetTimestampTrackingWhenRegionModified() throws Exception {
        setUpResetTrackingTest(ListS3.BY_TIMESTAMPS);

        assertFalse(listS3.isResetTracking());

        runner.run();

        assertEquals(TEST_TIMESTAMP, listS3.getListingSnapshot().getTimestamp());

        runner.setProperty(RegionUtil.REGION, Region.EU_CENTRAL_1.id());

        assertTrue(listS3.isResetTracking());

        runner.run();

        assertEquals(0, listS3.getListingSnapshot().getTimestamp());
        mockStateManager.assertStateEquals(ListS3.CURRENT_TIMESTAMP, "0", Scope.CLUSTER);

        assertFalse(listS3.isResetTracking());
    }

    @Test
    void testResetTimestampTrackingWhenPrefixModified() throws Exception {
        setUpResetTrackingTest(ListS3.BY_TIMESTAMPS);

        assertFalse(listS3.isResetTracking());

        runner.run();

        assertEquals(TEST_TIMESTAMP, listS3.getListingSnapshot().getTimestamp());

        runner.setProperty(ListS3.PREFIX, "prefix2");

        assertTrue(listS3.isResetTracking());

        runner.run();

        assertEquals(0, listS3.getListingSnapshot().getTimestamp());
        mockStateManager.assertStateEquals(ListS3.CURRENT_TIMESTAMP, "0", Scope.CLUSTER);

        assertFalse(listS3.isResetTracking());
    }

    @Test
    void testResetTimestampTrackingWhenStrategyModified() throws Exception {
        setUpResetTrackingTest(ListS3.BY_TIMESTAMPS);

        assertFalse(listS3.isResetTracking());

        runner.run();

        assertEquals(TEST_TIMESTAMP, listS3.getListingSnapshot().getTimestamp());

        runner.setProperty(ListS3.LISTING_STRATEGY, ListS3.NO_TRACKING);

        assertTrue(listS3.isResetTracking());

        runner.run();

        assertEquals(0, listS3.getListingSnapshot().getTimestamp());
        mockStateManager.assertStateNotSet(ListS3.CURRENT_TIMESTAMP, Scope.CLUSTER);

        assertFalse(listS3.isResetTracking());
    }

    @Test
    void testResetEntityTrackingWhenBucketModified() throws Exception {
        setUpResetTrackingTest(ListS3.BY_ENTITIES);

        assertFalse(listS3.isResetTracking());

        runner.run();

        assertNotNull(listS3.getListedEntityTracker());

        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "otherBucket");

        assertTrue(listS3.isResetTracking());

        runner.run();

        assertNotNull(listS3.getListedEntityTracker());
        verify(mockCache).remove(eq("ListedEntities::" + listS3.getIdentifier()), any());

        assertFalse(listS3.isResetTracking());
    }

    @Test
    void testResetEntityTrackingWhenRegionModified() throws Exception {

        setUpResetTrackingTest(ListS3.BY_ENTITIES);

        assertFalse(listS3.isResetTracking());

        runner.run();

        assertNotNull(listS3.getListedEntityTracker());

        runner.setProperty(RegionUtil.REGION, Region.EU_CENTRAL_1.id());

        assertTrue(listS3.isResetTracking());

        runner.run();

        assertNotNull(listS3.getListedEntityTracker());
        verify(mockCache).remove(eq("ListedEntities::" + listS3.getIdentifier()), any());

        assertFalse(listS3.isResetTracking());
    }

    @Test
    void testResetEntityTrackingWhenPrefixModified() throws Exception {
        setUpResetTrackingTest(ListS3.BY_ENTITIES);

        assertFalse(listS3.isResetTracking());

        runner.run();

        assertNotNull(listS3.getListedEntityTracker());

        runner.setProperty(ListS3.PREFIX, "prefix2");

        assertTrue(listS3.isResetTracking());

        runner.run();

        assertNotNull(listS3.getListedEntityTracker());
        verify(mockCache).remove(eq("ListedEntities::" + listS3.getIdentifier()), any());

        assertFalse(listS3.isResetTracking());
    }

    @Test
    void testResetEntityTrackingWhenStrategyModified() throws Exception {
        setUpResetTrackingTest(ListS3.BY_ENTITIES);

        assertFalse(listS3.isResetTracking());

        runner.run();

        assertNotNull(listS3.getListedEntityTracker());

        runner.setProperty(ListS3.LISTING_STRATEGY, ListS3.NO_TRACKING);

        assertTrue(listS3.isResetTracking());

        runner.run();

        assertNull(listS3.getListedEntityTracker());
        verify(mockCache).remove(eq("ListedEntities::" + listS3.getIdentifier()), any());

        assertFalse(listS3.isResetTracking());
    }

    private void setUpResetTrackingTest(AllowableValue listingStrategy) throws Exception {
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.LISTING_STRATEGY, listingStrategy);
        runner.setProperty(ListS3.PREFIX, "prefix1");

        if (listingStrategy == ListS3.BY_TIMESTAMPS) {
            mockStateManager.setState(Map.of(ListS3.CURRENT_TIMESTAMP, Long.toString(TEST_TIMESTAMP), ListS3.CURRENT_KEY_PREFIX + "0", "file"), Scope.CLUSTER);
        } else if (listingStrategy == ListS3.BY_ENTITIES) {
            String serviceId = "DistributedMapCacheClient";
            when(mockCache.getIdentifier()).thenReturn(serviceId);
            runner.addControllerService(serviceId, mockCache);
            runner.enableControllerService(mockCache);
            runner.setProperty(ListS3.TRACKING_STATE_CACHE, serviceId);
        }

        ListObjectsResponse response = ListObjectsResponse.builder()
                .isTruncated(false)
                .build();
        when(mockS3Client.listObjects(any(ListObjectsRequest.class))).thenReturn(response);
    }

    @Test
    public void testListV1PaginationWithoutDelimiter() {
        final List<String> firstPageKeys = List.of("key-0001", "key-0002", "key-0003");
        final List<String> secondPageKeys = List.of("key-0004", "key-0005", "key-0006");
        setupV1PaginationMocks(firstPageKeys, null, secondPageKeys, null);

        runner.run();

        final List<ListObjectsRequest> requests = captureListObjectsRequests(2);
        assertNull(requests.get(0).marker());
        assertEquals("key-0003", requests.get(1).marker());

        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 6);
    }

    @Test
    public void testListV1PaginationWithDelimiter() {
        runner.setProperty(ListS3.DELIMITER, "/");

        final List<String> firstPageKeys = List.of("key-0001", "key-0002");
        final List<String> secondPageKeys = List.of("key-0003", "key-0004");
        setupV1PaginationMocks(firstPageKeys, "key-0002", secondPageKeys, null);

        runner.run();

        final List<ListObjectsRequest> requests = captureListObjectsRequests(2);
        assertNull(requests.get(0).marker());
        assertEquals("key-0002", requests.get(1).marker());

        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 4);
    }

    @Test
    public void testListV1PaginationWithEmptyContentsAndNoNextMarker() {
        final ListObjectsResponse firstPageResponse = ListObjectsResponse.builder()
                .contents(Collections.emptyList())
                .isTruncated(true)
                .build();

        final List<String> secondPageKeys = List.of("key-0001", "key-0002");
        final ListObjectsResponse secondPageResponse = buildListObjectsResponse(secondPageKeys, false, null);

        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(firstPageResponse)
                .thenReturn(secondPageResponse);

        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.LIST_TYPE, "1");

        runner.run();

        final List<ListObjectsRequest> requests = captureListObjectsRequests(2);
        assertNull(requests.get(0).marker());
        assertNull(requests.get(1).marker());

        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 2);
    }

    @Test
    public void testTrackingEntitiesListsAllPages() throws Exception {
        enableEntityTracking();
        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(buildSizedListObjectsResponse(List.of("key-0001", "key-0002", "key-0003"), true))
                .thenReturn(buildSizedListObjectsResponse(List.of("key-0004", "key-0005"), false));

        runner.run();

        final List<ListObjectsRequest> requests = captureListObjectsRequests(2);
        assertNull(requests.get(0).marker());
        assertEquals("key-0003", requests.get(1).marker());
        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 5);

        @SuppressWarnings("unchecked")
        final ArgumentCaptor<Map<String, ListedEntity>> persistedEntities = ArgumentCaptor.forClass(Map.class);
        verify(mockCache).put(eq("ListedEntities::" + listS3.getIdentifier()), persistedEntities.capture(), any(), any());
        assertEquals(Set.of("key-0001_null", "key-0002_null", "key-0003_null", "key-0004_null", "key-0005_null"), persistedEntities.getValue().keySet());
    }

    @Test
    public void testTrackingEntitiesListsObjectsAgainWhenWritingListingFails() throws Exception {
        enableEntityTracking();
        final MockRecordWriter failingRecordWriter = new MockRecordWriter(null, false, 1);
        runner.addControllerService("failing-record-writer", failingRecordWriter);
        runner.enableControllerService(failingRecordWriter);
        final MockRecordWriter recordWriter = new MockRecordWriter(null, false);
        runner.addControllerService("record-writer", recordWriter);
        runner.enableControllerService(recordWriter);
        runner.setProperty(ListS3.RECORD_WRITER, "failing-record-writer");

        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(buildSizedListObjectsResponse(List.of("key-0001", "key-0002"), false));

        // Writing the second record fails, so the listing FlowFile is rolled back and neither object is emitted
        assertThrows(AssertionError.class, () -> runner.run());
        runner.assertTransferCount(ListS3.REL_SUCCESS, 0);
        verify(mockCache, Mockito.never()).put(any(), any(), any(), any());

        runner.setProperty(ListS3.RECORD_WRITER, "record-writer");
        runner.run();

        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 1);
        runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS).getFirst().assertAttributeEquals("record.count", "2");
    }

    @Test
    public void testTrackingEntitiesListsObjectsAgainWhenClosingFailedListingAlsoFails() throws Exception {
        enableEntityTracking();
        // A full content repository fails the second record and then fails closing the writer as well
        final RecordSetWriter failingWriter = mock(RecordSetWriter.class);
        when(failingWriter.write(any(Record.class)))
                .thenReturn(WriteResult.EMPTY)
                .thenThrow(new IOException("No space left on device"));
        Mockito.doThrow(new FlowFileAccessException("Stream is closed")).when(failingWriter).close();
        final RecordSetWriterFactory failingWriterFactory = mock(RecordSetWriterFactory.class);
        when(failingWriterFactory.getIdentifier()).thenReturn("failing-record-writer");
        when(failingWriterFactory.createWriter(any(), any(), any(), any(FlowFile.class))).thenReturn(failingWriter);
        runner.addControllerService("failing-record-writer", failingWriterFactory);
        runner.enableControllerService(failingWriterFactory);
        final MockRecordWriter recordWriter = new MockRecordWriter(null, false);
        runner.addControllerService("record-writer", recordWriter);
        runner.enableControllerService(recordWriter);
        runner.setProperty(ListS3.RECORD_WRITER, "failing-record-writer");

        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(buildSizedListObjectsResponse(List.of("key-0001", "key-0002"), false));

        assertThrows(AssertionError.class, () -> runner.run());
        runner.assertTransferCount(ListS3.REL_SUCCESS, 0);
        verify(mockCache, Mockito.never()).put(any(), any(), any(), any());

        runner.setProperty(ListS3.RECORD_WRITER, "record-writer");
        runner.run();

        // key-0001 was written before the failure and must not be treated as already listed
        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 1);
        runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS).getFirst().assertAttributeEquals("record.count", "2");
    }

    @Test
    public void testTrackingEntitiesListsObjectsAgainAfterError() throws Exception {
        enableEntityTracking();
        // Running out of heap while listing throws an Error, which is not an Exception
        final RecordSetWriter failingWriter = mock(RecordSetWriter.class);
        when(failingWriter.write(any(Record.class)))
                .thenReturn(WriteResult.EMPTY)
                .thenThrow(new OutOfMemoryError("Java heap space"));
        final RecordSetWriterFactory failingWriterFactory = mock(RecordSetWriterFactory.class);
        when(failingWriterFactory.getIdentifier()).thenReturn("failing-record-writer");
        when(failingWriterFactory.createWriter(any(), any(), any(), any(FlowFile.class))).thenReturn(failingWriter);
        runner.addControllerService("failing-record-writer", failingWriterFactory);
        runner.enableControllerService(failingWriterFactory);
        final MockRecordWriter recordWriter = new MockRecordWriter(null, false);
        runner.addControllerService("record-writer", recordWriter);
        runner.enableControllerService(recordWriter);
        runner.setProperty(ListS3.RECORD_WRITER, "failing-record-writer");

        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(buildSizedListObjectsResponse(List.of("key-0001", "key-0002"), false));

        assertThrows(AssertionError.class, () -> runner.run());
        runner.assertTransferCount(ListS3.REL_SUCCESS, 0);
        verify(mockCache, Mockito.never()).put(any(), any(), any(), any());

        runner.setProperty(ListS3.RECORD_WRITER, "record-writer");
        runner.run();

        // key-0001 was written before the Error and must not be treated as already listed
        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 1);
        runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS).getFirst().assertAttributeEquals("record.count", "2");
    }

    @Test
    public void testTrackingEntitiesEmitsOnlyNewOrUpdatedObjectsOnLaterRuns() throws Exception {
        enableEntityTracking();
        final Instant firstModified = Instant.now().minus(10, ChronoUnit.MINUTES);
        final S3Object unchanged = S3Object.builder().key("unchanged").lastModified(firstModified).size(10L).build();
        final S3Object overwritten = S3Object.builder().key("overwritten").lastModified(firstModified).size(10L).build();

        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(ListObjectsResponse.builder().contents(unchanged).isTruncated(true).build())
                .thenReturn(ListObjectsResponse.builder().contents(overwritten).isTruncated(false).build());
        runner.run(1, false, true);
        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 2);
        runner.clearTransferState();

        // Second run: both tracked objects are unchanged, one new object appears on the second page
        final S3Object added = S3Object.builder().key("added").lastModified(Instant.now()).size(10L).build();
        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(ListObjectsResponse.builder().contents(unchanged).isTruncated(true).build())
                .thenReturn(ListObjectsResponse.builder().contents(overwritten, added).isTruncated(false).build());
        runner.run(1, false, false);
        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 1);
        runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS).getFirst().assertAttributeEquals("filename", "added");
        runner.clearTransferState();

        // Third run: one tracked object is overwritten in place with a newer timestamp and a different size
        final S3Object overwrittenAgain = S3Object.builder().key("overwritten").lastModified(Instant.now()).size(20L).build();
        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(ListObjectsResponse.builder().contents(unchanged).isTruncated(true).build())
                .thenReturn(ListObjectsResponse.builder().contents(overwrittenAgain, added).isTruncated(false).build());
        runner.run(1, true, false);
        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 1);
        runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS).getFirst().assertAttributeEquals("filename", "overwritten");
    }

    @Test
    public void testTrackingEntitiesPerObjectStoresEachObjectAndListsOnlyNewOrUpdatedObjects() throws Exception {
        final InMemoryCacheClient cache = enablePerObjectEntityTracking();
        final Instant firstModified = Instant.now().minus(10, ChronoUnit.MINUTES);
        final List<S3Object> firstPage = List.of(sizedObject("key-0001", firstModified, 10L), sizedObject("key-0002", firstModified, 10L),
                sizedObject("key-0003", firstModified, 10L));
        final List<S3Object> secondPage = List.of(sizedObject("key-0004", firstModified, 10L), sizedObject("key-0005", firstModified, 10L));

        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(ListObjectsResponse.builder().contents(firstPage).isTruncated(true).build())
                .thenReturn(ListObjectsResponse.builder().contents(secondPage).isTruncated(false).build());
        runner.run(1, false, true);

        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 5);
        assertEquals(5, cache.size());
        // One cache lookup per page of the listing
        assertEquals(2, cache.getSubMapCalls());
        runner.clearTransferState();

        // Second run: nothing changed
        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(ListObjectsResponse.builder().contents(firstPage).isTruncated(true).build())
                .thenReturn(ListObjectsResponse.builder().contents(secondPage).isTruncated(false).build());
        runner.run(1, false, false);
        runner.assertTransferCount(ListS3.REL_SUCCESS, 0);

        // Third run: one object is overwritten in place with a newer timestamp and a different size
        final S3Object overwritten = sizedObject("key-0005", Instant.now(), 20L);
        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(ListObjectsResponse.builder().contents(firstPage).isTruncated(true).build())
                .thenReturn(ListObjectsResponse.builder().contents(secondPage.getFirst(), overwritten).isTruncated(false).build());
        runner.run(1, true, false);
        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 1);
        runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS).getFirst().assertAttributeEquals("filename", "key-0005");
        assertEquals(5, cache.size());
    }

    @Test
    public void testTrackingEntitiesPerObjectCommitsAndStoresEveryBatchWithRecordWriter() throws Exception {
        final InMemoryCacheClient cache = enablePerObjectEntityTracking();
        final MockRecordWriter recordWriter = new MockRecordWriter(null, false);
        runner.addControllerService("record-writer", recordWriter);
        runner.enableControllerService(recordWriter);
        runner.setProperty(ListS3.RECORD_WRITER, "record-writer");
        runner.setProperty(ListS3.BATCH_SIZE, "2");

        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(buildSizedListObjectsResponse(List.of("key-0001", "key-0002", "key-0003"), true))
                .thenReturn(buildSizedListObjectsResponse(List.of("key-0004", "key-0005"), false));
        runner.run();

        final List<MockFlowFile> flowFiles = runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS);
        assertEquals(2, flowFiles.size());
        flowFiles.get(0).assertAttributeEquals("record.count", "3");
        flowFiles.get(1).assertAttributeEquals("record.count", "2");
        assertEquals(2, cache.getPutAllCalls());
        assertEquals(5, cache.size());
    }

    @Test
    public void testTrackingEntitiesPerObjectListsObjectsAgainWhenWritingListingFails() throws Exception {
        final InMemoryCacheClient cache = enablePerObjectEntityTracking();
        final MockRecordWriter failingRecordWriter = new MockRecordWriter(null, false, 1);
        runner.addControllerService("failing-record-writer", failingRecordWriter);
        runner.enableControllerService(failingRecordWriter);
        final MockRecordWriter recordWriter = new MockRecordWriter(null, false);
        runner.addControllerService("record-writer", recordWriter);
        runner.enableControllerService(recordWriter);
        runner.setProperty(ListS3.RECORD_WRITER, "failing-record-writer");

        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(buildSizedListObjectsResponse(List.of("key-0001", "key-0002"), false));

        // Writing the second record fails, so the listing is rolled back and nothing is stored in the cache
        runner.run();
        runner.assertTransferCount(ListS3.REL_SUCCESS, 0);
        assertEquals(0, cache.size());

        runner.setProperty(ListS3.RECORD_WRITER, "record-writer");
        runner.run();

        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 1);
        runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS).getFirst().assertAttributeEquals("record.count", "2");
        assertEquals(2, cache.size());
    }

    @Test
    public void testTrackingEntitiesPerObjectListsObjectsAgainAfterError() throws Exception {
        final InMemoryCacheClient cache = enablePerObjectEntityTracking();
        final RecordSetWriter failingWriter = mock(RecordSetWriter.class);
        when(failingWriter.write(any(Record.class)))
                .thenReturn(WriteResult.EMPTY)
                .thenThrow(new OutOfMemoryError("Java heap space"));
        final RecordSetWriterFactory failingWriterFactory = mock(RecordSetWriterFactory.class);
        when(failingWriterFactory.getIdentifier()).thenReturn("failing-record-writer");
        when(failingWriterFactory.createWriter(any(), any(), any(), any(FlowFile.class))).thenReturn(failingWriter);
        runner.addControllerService("failing-record-writer", failingWriterFactory);
        runner.enableControllerService(failingWriterFactory);
        final MockRecordWriter recordWriter = new MockRecordWriter(null, false);
        runner.addControllerService("record-writer", recordWriter);
        runner.enableControllerService(recordWriter);
        runner.setProperty(ListS3.RECORD_WRITER, "failing-record-writer");

        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(buildSizedListObjectsResponse(List.of("key-0001", "key-0002"), false));

        assertThrows(AssertionError.class, () -> runner.run());
        runner.assertTransferCount(ListS3.REL_SUCCESS, 0);
        assertEquals(0, cache.size());

        runner.setProperty(ListS3.RECORD_WRITER, "record-writer");
        runner.run();

        // key-0001 was written before the Error and must not be treated as already listed
        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 1);
        runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS).getFirst().assertAttributeEquals("record.count", "2");
    }

    @Test
    public void testTrackingEntitiesPerObjectSkipsObjectsOlderThanTrackingWindow() throws Exception {
        final InMemoryCacheClient cache = enablePerObjectEntityTracking();
        final S3Object old = sizedObject("old", Instant.now().minus(2, ChronoUnit.HOURS), 10L);
        final S3Object recent = sizedObject("recent", Instant.now().minus(5, ChronoUnit.MINUTES), 10L);
        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(ListObjectsResponse.builder().contents(old, recent).isTruncated(false).build());

        runner.run();

        runner.assertAllFlowFilesTransferred(ListS3.REL_SUCCESS, 1);
        runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS).getFirst().assertAttributeEquals("filename", "recent");
        assertEquals(1, cache.size());
    }

    @Test
    public void testTrackingEntitiesPerObjectRequiresTrackingTimeWindowInitialListingTarget() throws Exception {
        enablePerObjectEntityTracking();
        runner.assertValid();

        runner.setProperty(ListS3.INITIAL_LISTING_TARGET, ListedEntityTracker.INITIAL_LISTING_TARGET_ALL);
        runner.assertNotValid();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testPreviousDaysListsPrefixAndOnePreviousDayPerRun(final boolean entryPerObject) throws Exception {
        final Map<String, List<S3Object>> bucket = enablePreviousDays(entryPerObject, 3);
        final Instant lastModified = Instant.now().minus(1, ChronoUnit.MINUTES);
        for (final String day : List.of("20261229", "20261228", "20261227", "20261226", "20261225")) {
            bucket.put("logs/" + day + "/", List.of(sizedObject("logs/" + day + "/a", lastModified, 10L)));
        }

        runner.run(4, true, true);

        // 20261225 is older than the three previous days, and no object is listed twice
        assertEquals(List.of("logs/20261229/a", "logs/20261228/a", "logs/20261227/a", "logs/20261226/a"), getListedKeys());
        assertEquals(List.of("logs/20261229/", "logs/20261228/", "logs/20261229/", "logs/20261227/",
                "logs/20261229/", "logs/20261226/", "logs/20261229/", "logs/20261228/"), getRequestedPrefixes(8));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testPreviousDaysDoesNotListObjectsAgainWhenDateChanges(final boolean entryPerObject) throws Exception {
        final Map<String, List<S3Object>> bucket = enablePreviousDays(entryPerObject, 1);
        // The date of an Expression Language prefix changes without a property modification, which would reset the tracking
        runner.setProperty(ListS3.PREFIX, "logs/${test.day}/");
        runner.setEnvironmentVariableValue("test.day", "20261228");
        final Instant lastModified = Instant.now().minus(1, ChronoUnit.MINUTES);
        final S3Object beforeMidnight = sizedObject("logs/20261228/before", lastModified, 10L);
        bucket.put("logs/20261228/", List.of(beforeMidnight));
        runner.run(1, false, true);
        assertEquals(List.of("logs/20261228/before"), getListedKeys());
        runner.clearTransferState();

        runner.setEnvironmentVariableValue("test.day", "20261229");
        bucket.put("logs/20261228/", List.of(beforeMidnight, sizedObject("logs/20261228/late", Instant.now(), 10L)));
        bucket.put("logs/20261229/", List.of(sizedObject("logs/20261229/new", Instant.now(), 10L)));
        runner.run(1, true, false);
        assertEquals(List.of("logs/20261229/new", "logs/20261228/late"), getListedKeys());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testPreviousDaysTriesFailedDayAgainAndKeepsCurrentDay(final boolean entryPerObject) throws Exception {
        final Map<String, List<S3Object>> bucket = enablePreviousDays(entryPerObject, 2);
        final Instant lastModified = Instant.now().minus(1, ChronoUnit.MINUTES);
        bucket.put("logs/20261229/", List.of(sizedObject("logs/20261229/a", lastModified, 10L)));
        bucket.put("logs/20261228/", null);

        // A null value makes the S3 request fail
        if (entryPerObject) {
            runner.run(1, false, true);
        } else {
            assertThrows(AssertionError.class, () -> runner.run(1, false, true));
        }
        assertEquals(List.of("logs/20261229/a"), getListedKeys());
        mockStateManager.assertStateNotSet(ListS3.LAST_PREVIOUS_DAY, Scope.CLUSTER);
        runner.clearTransferState();

        bucket.put("logs/20261228/", List.of(sizedObject("logs/20261228/a", lastModified, 10L)));
        runner.run(1, true, false);
        assertEquals(List.of("logs/20261228/a"), getListedKeys());
        mockStateManager.assertStateEquals(ListS3.LAST_PREVIOUS_DAY, "1", Scope.CLUSTER);
    }

    @Test
    public void testPreviousDaysContinuesAfterRestartAndStartsAgainWhenPrefixModified() throws Exception {
        enablePreviousDays(true, 3);
        runner.run();
        mockStateManager.assertStateEquals(ListS3.LAST_PREVIOUS_DAY, "1", Scope.CLUSTER);
        runner.run();
        mockStateManager.assertStateEquals(ListS3.LAST_PREVIOUS_DAY, "2", Scope.CLUSTER);

        runner.setProperty(ListS3.PREFIX, "other/20261229/");
        runner.run();
        mockStateManager.assertStateEquals(ListS3.LAST_PREVIOUS_DAY, "1", Scope.CLUSTER);

        // Fewer days than the stored position: start again with yesterday
        runner.run(2);
        mockStateManager.assertStateEquals(ListS3.LAST_PREVIOUS_DAY, "3", Scope.CLUSTER);
        runner.setProperty(ListS3.PREVIOUS_DAYS, "2");
        runner.run();
        mockStateManager.assertStateEquals(ListS3.LAST_PREVIOUS_DAY, "1", Scope.CLUSTER);
    }

    @Test
    public void testPreviousDaysBacklogIncludesPreviousDays() throws Exception {
        final Map<String, List<S3Object>> bucket = enablePreviousDays(true, 2);
        for (final String day : List.of("20261229", "20261228", "20261227", "20261226")) {
            bucket.put("logs/" + day + "/", List.of(sizedObject("logs/" + day + "/a", Instant.now(), 10L)));
        }
        final Backlog backlog = listS3.getBacklog(runner.getProcessContext()).orElseThrow();
        assertEquals(3, backlog.getFlowFileCount().orElseThrow());
    }

    @Test
    public void testPreviousDaysRequiresOneDateInPrefix() throws Exception {
        enablePreviousDays(true, 1);
        runner.assertValid();
        for (final String prefix : List.of("logs/", "logs/2026-12-29/", "logs/20261329/", "logs/120261229/", "20261228/20261229/")) {
            runner.setProperty(ListS3.PREFIX, prefix);
            runner.assertNotValid();
        }
        runner.removeProperty(ListS3.PREFIX);
        runner.assertNotValid();

        runner.setProperty(ListS3.PREFIX, "logs/${now():format('yyyyMMdd')}/");
        runner.assertValid();
        runner.setProperty(ListS3.PREFIX, "logs/");
        runner.setProperty(ListS3.PREVIOUS_DAYS, "0");
        runner.assertValid();
    }

    @Test
    public void testPreviousDayPrefix() {
        assertEquals("logs/20261228/", ListS3.getPreviousDayPrefix("logs/20261229/", 1));
        assertEquals("logs/20261231/", ListS3.getPreviousDayPrefix("logs/20270102/", 2));
        assertEquals("20280228-x", ListS3.getPreviousDayPrefix("20280301-x", 2));
    }

    /**
     * Returns the simulated bucket: the objects by prefix, where a null value makes the request fail.
     */
    private Map<String, List<S3Object>> enablePreviousDays(final boolean entryPerObject, final int previousDays) throws InitializationException {
        enablePerObjectEntityTracking();
        runner.setProperty(ListS3.ENTITY_TRACKING_STATE_STORAGE, entryPerObject ? ListS3.ENTITY_STATE_ENTRY_PER_OBJECT : ListS3.ENTITY_STATE_SINGLE_ENTRY);
        runner.setProperty(ListS3.PREFIX, "logs/20261229/");
        runner.setProperty(ListS3.PREVIOUS_DAYS, String.valueOf(previousDays));

        final Map<String, List<S3Object>> bucket = new HashMap<>();
        when(mockS3Client.listObjects(any(ListObjectsRequest.class))).thenAnswer(invocation -> {
            final List<S3Object> objects = bucket.getOrDefault(invocation.<ListObjectsRequest>getArgument(0).prefix(), List.of());
            if (objects == null) {
                throw new IllegalStateException("Read timed out");
            }
            return ListObjectsResponse.builder().contents(objects).isTruncated(false).build();
        });
        return bucket;
    }

    private List<String> getListedKeys() {
        return runner.getFlowFilesForRelationship(ListS3.REL_SUCCESS).stream().map(flowFile -> flowFile.getAttribute("filename")).toList();
    }

    private List<String> getRequestedPrefixes(final int expectedCount) {
        return captureListObjectsRequests(expectedCount).stream().map(ListObjectsRequest::prefix).toList();
    }

    private InMemoryCacheClient enablePerObjectEntityTracking() throws InitializationException {
        final InMemoryCacheClient cache = new InMemoryCacheClient();
        runner.addControllerService("in-memory-cache", cache);
        runner.enableControllerService(cache);

        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.LISTING_STRATEGY, ListS3.BY_ENTITIES);
        runner.setProperty(ListS3.LIST_TYPE, "1");
        runner.setProperty(ListS3.TRACKING_STATE_CACHE, "in-memory-cache");
        runner.setProperty(ListS3.TRACKING_TIME_WINDOW, "1 hour");
        runner.setProperty(ListS3.INITIAL_LISTING_TARGET, ListedEntityTracker.INITIAL_LISTING_TARGET_WINDOW);
        runner.setProperty(ListS3.ENTITY_TRACKING_STATE_STORAGE, ListS3.ENTITY_STATE_ENTRY_PER_OBJECT);
        return cache;
    }

    private static S3Object sizedObject(final String key, final Instant lastModified, final long size) {
        return S3Object.builder().key(key).lastModified(lastModified).size(size).build();
    }

    private void enableEntityTracking() throws InitializationException {
        final String serviceId = "DistributedMapCacheClient";
        when(mockCache.getIdentifier()).thenReturn(serviceId);
        runner.addControllerService(serviceId, mockCache);
        runner.enableControllerService(mockCache);

        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.LISTING_STRATEGY, ListS3.BY_ENTITIES);
        runner.setProperty(ListS3.LIST_TYPE, "1");
        runner.setProperty(ListS3.TRACKING_STATE_CACHE, serviceId);
    }

    private ListObjectsResponse buildSizedListObjectsResponse(final List<String> keys, final boolean isTruncated) {
        final Instant lastModified = Instant.now();
        final List<S3Object> objects = keys.stream()
                .map(key -> S3Object.builder().key(key).lastModified(lastModified).size(10L).build())
                .toList();

        return ListObjectsResponse.builder()
                .contents(objects)
                .isTruncated(isTruncated)
                .build();
    }

    private void setupV1PaginationMocks(final List<String> firstPageKeys, final String firstPageNextMarker,
                                        final List<String> secondPageKeys, final String secondPageNextMarker) {
        runner.setProperty(RegionUtil.REGION, "eu-west-1");
        runner.setProperty(ListS3.BUCKET_WITHOUT_DEFAULT_VALUE, "test-bucket");
        runner.setProperty(ListS3.LIST_TYPE, "1");

        final ListObjectsResponse firstPageResponse = buildListObjectsResponse(firstPageKeys, true, firstPageNextMarker);
        final ListObjectsResponse secondPageResponse = buildListObjectsResponse(secondPageKeys, false, secondPageNextMarker);

        when(mockS3Client.listObjects(any(ListObjectsRequest.class)))
                .thenReturn(firstPageResponse)
                .thenReturn(secondPageResponse);
    }

    private ListObjectsResponse buildListObjectsResponse(final List<String> keys, final boolean isTruncated, final String nextMarker) {
        final Instant lastModified = Instant.now();
        final List<S3Object> objects = keys.stream()
                .map(key -> S3Object.builder().key(key).lastModified(lastModified).build())
                .toList();

        return ListObjectsResponse.builder()
                .contents(objects)
                .isTruncated(isTruncated)
                .nextMarker(nextMarker)
                .build();
    }

    private List<ListObjectsRequest> captureListObjectsRequests(final int expectedCount) {
        final ArgumentCaptor<ListObjectsRequest> captureRequest = ArgumentCaptor.forClass(ListObjectsRequest.class);
        verify(mockS3Client, Mockito.times(expectedCount)).listObjects(captureRequest.capture());
        return captureRequest.getAllValues();
    }

    @Test
    void testMigration() {
        final PropertyMigrationResult propertyMigrationResult = runner.migrateProperties();
        final Map<String, String> expectedRenamed =
                Map.ofEntries(Map.entry("listing-strategy", ListS3.LISTING_STRATEGY.getName()),
                        Map.entry("delimiter", ListS3.DELIMITER.getName()),
                        Map.entry("prefix", ListS3.PREFIX.getName()),
                        Map.entry("use-versions", ListS3.USE_VERSIONS.getName()),
                        Map.entry("list-type", ListS3.LIST_TYPE.getName()),
                        Map.entry("min-age", ListS3.MIN_AGE.getName()),
                        Map.entry("max-age", ListS3.MAX_AGE.getName()),
                        Map.entry("write-s3-object-tags", ListS3.WRITE_OBJECT_TAGS.getName()),
                        Map.entry("requester-pays", ListS3.REQUESTER_PAYS.getName()),
                        Map.entry("write-s3-user-metadata", ListS3.WRITE_USER_METADATA.getName()),
                        Map.entry("record-writer", ListS3.RECORD_WRITER.getName()),
                        Map.entry("canned-acl", AbstractS3Processor.CANNED_ACL.getName()),
                        Map.entry("encryption-service", AbstractS3Processor.ENCRYPTION_SERVICE.getName()),
                        Map.entry("use-chunked-encoding", AbstractS3Processor.USE_CHUNKED_ENCODING.getName()),
                        Map.entry("use-path-style-access", AbstractS3Processor.USE_PATH_STYLE_ACCESS.getName()),
                        Map.entry("aws-region", RegionUtil.REGION.getName()),
                        Map.entry(AbstractAwsProcessor.OBSOLETE_AWS_CREDENTIALS_PROVIDER_SERVICE_PROPERTY_NAME, AbstractAwsProcessor.AWS_CREDENTIALS_PROVIDER_SERVICE.getName()),
                        Map.entry(ListedEntityTracker.OLD_TRACKING_STATE_CACHE_PROPERTY_NAME, ListS3.TRACKING_STATE_CACHE.getName()),
                        Map.entry(ListedEntityTracker.OLD_TRACKING_TIME_WINDOW_PROPERTY_NAME, ListS3.TRACKING_TIME_WINDOW.getName()),
                        Map.entry(ListedEntityTracker.OLD_INITIAL_LISTING_TARGET_PROPERTY_NAME, ListS3.INITIAL_LISTING_TARGET.getName()),
                        Map.entry(ProxyServiceMigration.OBSOLETE_PROXY_CONFIGURATION_SERVICE, ProxyServiceMigration.PROXY_CONFIGURATION_SERVICE)
                );

        assertEquals(expectedRenamed, propertyMigrationResult.getPropertiesRenamed());

        Set<String> expectedRemoved = Set.of(
                "Signer Override",
                "custom-signer-class-name",
                "Custom Signer Class Name",
                "custom-signer-module-location",
                "Custom Signer Module Location",
                ObsoleteAbstractAwsProcessorProperties.OBSOLETE_ACCESS_KEY.getValue(),
                ObsoleteAbstractAwsProcessorProperties.OBSOLETE_SECRET_KEY.getValue(),
                ObsoleteAbstractAwsProcessorProperties.OBSOLETE_CREDENTIALS_FILE.getValue(),
                ObsoleteAbstractAwsProcessorProperties.OBSOLETE_PROXY_HOST.getValue(),
                ObsoleteAbstractAwsProcessorProperties.OBSOLETE_PROXY_PORT.getValue(),
                ObsoleteAbstractAwsProcessorProperties.OBSOLETE_PROXY_USERNAME.getValue(),
                ObsoleteAbstractAwsProcessorProperties.OBSOLETE_PROXY_PASSWORD.getValue()
        );

        assertEquals(expectedRemoved, propertyMigrationResult.getPropertiesRemoved());
    }

    /**
     * Cache client that keeps entries in memory and counts the batch requests the per-object strategy makes.
     */
    private static class InMemoryCacheClient extends AbstractControllerService implements DistributedMapCacheClient {
        private final Map<String, byte[]> entries = new ConcurrentHashMap<>();
        private final AtomicInteger subMapCalls = new AtomicInteger();
        private final AtomicInteger putAllCalls = new AtomicInteger();

        int size() {
            return entries.size();
        }

        int getSubMapCalls() {
            return subMapCalls.get();
        }

        int getPutAllCalls() {
            return putAllCalls.get();
        }

        private static <T> byte[] toBytes(final T value, final Serializer<T> serializer) throws IOException {
            final ByteArrayOutputStream out = new ByteArrayOutputStream();
            serializer.serialize(value, out);
            return out.toByteArray();
        }

        private static <K> String toKey(final K key, final Serializer<K> serializer) throws IOException {
            return new String(toBytes(key, serializer), StandardCharsets.UTF_8);
        }

        @Override
        public <K, V> boolean putIfAbsent(final K key, final V value, final Serializer<K> keySerializer, final Serializer<V> valueSerializer) throws IOException {
            return entries.putIfAbsent(toKey(key, keySerializer), toBytes(value, valueSerializer)) == null;
        }

        @Override
        public <K, V> V getAndPutIfAbsent(final K key, final V value, final Serializer<K> keySerializer, final Serializer<V> valueSerializer,
                                          final Deserializer<V> valueDeserializer) throws IOException {
            final byte[] existing = entries.putIfAbsent(toKey(key, keySerializer), toBytes(value, valueSerializer));
            return existing == null ? null : valueDeserializer.deserialize(existing);
        }

        @Override
        public <K> boolean containsKey(final K key, final Serializer<K> keySerializer) throws IOException {
            return entries.containsKey(toKey(key, keySerializer));
        }

        @Override
        public <K, V> void put(final K key, final V value, final Serializer<K> keySerializer, final Serializer<V> valueSerializer) throws IOException {
            entries.put(toKey(key, keySerializer), toBytes(value, valueSerializer));
        }

        @Override
        public <K, V> void putAll(final Map<K, V> keysAndValues, final Serializer<K> keySerializer, final Serializer<V> valueSerializer) throws IOException {
            putAllCalls.incrementAndGet();
            for (final Map.Entry<K, V> entry : keysAndValues.entrySet()) {
                put(entry.getKey(), entry.getValue(), keySerializer, valueSerializer);
            }
        }

        @Override
        public <K, V> V get(final K key, final Serializer<K> keySerializer, final Deserializer<V> valueDeserializer) throws IOException {
            final byte[] value = entries.get(toKey(key, keySerializer));
            return value == null ? null : valueDeserializer.deserialize(value);
        }

        @Override
        public <K, V> Map<K, V> subMap(final Set<K> keys, final Serializer<K> keySerializer, final Deserializer<V> valueDeserializer) throws IOException {
            subMapCalls.incrementAndGet();
            final Map<K, V> results = new HashMap<>();
            for (final K key : keys) {
                results.put(key, get(key, keySerializer, valueDeserializer));
            }
            return results;
        }

        @Override
        public <K> boolean remove(final K key, final Serializer<K> serializer) throws IOException {
            return entries.remove(toKey(key, serializer)) != null;
        }

        @Override
        public void close() {
        }
    }
}
