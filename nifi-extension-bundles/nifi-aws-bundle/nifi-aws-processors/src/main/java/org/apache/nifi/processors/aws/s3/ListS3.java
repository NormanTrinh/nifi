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

import org.apache.nifi.annotation.behavior.InputRequirement;
import org.apache.nifi.annotation.behavior.InputRequirement.Requirement;
import org.apache.nifi.annotation.behavior.PrimaryNodeOnly;
import org.apache.nifi.annotation.behavior.Stateful;
import org.apache.nifi.annotation.behavior.TriggerSerially;
import org.apache.nifi.annotation.behavior.TriggerWhenEmpty;
import org.apache.nifi.annotation.behavior.WritesAttribute;
import org.apache.nifi.annotation.behavior.WritesAttributes;
import org.apache.nifi.annotation.configuration.DefaultSchedule;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.SeeAlso;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnScheduled;
import org.apache.nifi.annotation.notification.OnPrimaryNodeStateChange;
import org.apache.nifi.annotation.notification.PrimaryNodeState;
import org.apache.nifi.components.AllowableValue;
import org.apache.nifi.components.Backlog;
import org.apache.nifi.components.Backlog.Precision;
import org.apache.nifi.components.BacklogReportingException;
import org.apache.nifi.components.ConfigVerificationResult;
import org.apache.nifi.components.ConfigVerificationResult.Outcome;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.components.PropertyDescriptor.Builder;
import org.apache.nifi.components.ValidationContext;
import org.apache.nifi.components.ValidationResult;
import org.apache.nifi.components.Validator;
import org.apache.nifi.components.state.Scope;
import org.apache.nifi.components.state.StateManager;
import org.apache.nifi.components.state.StateMap;
import org.apache.nifi.distributed.cache.client.Deserializer;
import org.apache.nifi.distributed.cache.client.DistributedMapCacheClient;
import org.apache.nifi.distributed.cache.client.Serializer;
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.flowfile.attributes.CoreAttributes;
import org.apache.nifi.logging.ComponentLog;
import org.apache.nifi.migration.PropertyConfiguration;
import org.apache.nifi.processor.BacklogReportingProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.VerifiableProcessor;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.util.StandardValidators;
import org.apache.nifi.processor.util.list.ListableEntityWrapper;
import org.apache.nifi.processor.util.list.ListedEntity;
import org.apache.nifi.processor.util.list.ListedEntityTracker;
import org.apache.nifi.scheduling.SchedulingStrategy;
import org.apache.nifi.schema.access.SchemaNotFoundException;
import org.apache.nifi.serialization.RecordSetWriter;
import org.apache.nifi.serialization.RecordSetWriterFactory;
import org.apache.nifi.serialization.SimpleRecordSchema;
import org.apache.nifi.serialization.WriteResult;
import org.apache.nifi.serialization.record.MapRecord;
import org.apache.nifi.serialization.record.Record;
import org.apache.nifi.serialization.record.RecordField;
import org.apache.nifi.serialization.record.RecordFieldType;
import org.apache.nifi.serialization.record.RecordSchema;
import org.apache.nifi.util.FormatUtils;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsRequest;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.ObjectVersion;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.Tag;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.apache.nifi.processors.aws.region.RegionUtil.CUSTOM_REGION;
import static org.apache.nifi.processors.aws.region.RegionUtil.REGION;
import static org.apache.nifi.processors.aws.region.RegionUtil.getRegion;
import static org.apache.nifi.processors.aws.s3.util.S3Util.getRequestPayer;
import static org.apache.nifi.processors.aws.s3.util.S3Util.sanitizeETag;

@PrimaryNodeOnly
@TriggerSerially
@TriggerWhenEmpty
@InputRequirement(Requirement.INPUT_FORBIDDEN)
@Tags({"Amazon", "S3", "AWS", "list"})
@SeeAlso({FetchS3Object.class, PutS3Object.class, DeleteS3Object.class, CopyS3Object.class, GetS3ObjectMetadata.class, GetS3ObjectTags.class, TagS3Object.class})
@CapabilityDescription("Retrieves a listing of objects from an S3 bucket. For each object that is listed, creates a FlowFile that represents "
        + "the object so that it can be fetched in conjunction with FetchS3Object. This Processor is designed to run on Primary Node only "
        + "in a cluster. If the primary node changes, the new Primary Node will pick up where the previous node left off without duplicating "
        + "all of the data.")
@Stateful(scopes = Scope.CLUSTER, description = "After performing a listing of keys, the timestamp of the newest key is stored, "
        + "along with the keys that share that same timestamp. This allows the Processor to list only keys that have been added or modified after "
        + "this date the next time that the Processor is run. State is stored across the cluster so that this Processor can be run on Primary Node only and if a new Primary "
        + "Node is selected, the new node can pick up where the previous node left off, without duplicating the data. "
        + "When 'Previous Days to Check' is used, the last previous day that was listed is stored.")
@WritesAttributes({
        @WritesAttribute(attribute = "s3.bucket", description = "The name of the S3 bucket"),
        @WritesAttribute(attribute = "s3.region", description = "The region of the S3 bucket"),
        @WritesAttribute(attribute = "filename", description = "The name of the file"),
        @WritesAttribute(attribute = "s3.etag", description = "The ETag that can be used to see if the file has changed"),
        @WritesAttribute(attribute = "s3.isLatest", description = "A boolean indicating if this is the latest version of the object"),
        @WritesAttribute(attribute = "s3.lastModified", description = "The last modified time in milliseconds since epoch in UTC time"),
        @WritesAttribute(attribute = "s3.length", description = "The size of the object in bytes"),
        @WritesAttribute(attribute = "s3.storeClass", description = "The storage class of the object"),
        @WritesAttribute(attribute = "s3.version", description = "The version of the object, if applicable"),
        @WritesAttribute(attribute = "s3.tag.___", description = "If 'Write Object Tags' is set to 'True', the tags associated to the S3 object that is being listed " +
                "will be written as part of the FlowFile attributes"),
        @WritesAttribute(attribute = "s3.user.metadata.___", description = "If 'Write User Metadata' is set to 'True', the user defined metadata associated to the S3 object that is being listed " +
                "will be written as part of the FlowFile attributes")})
@DefaultSchedule(strategy = SchedulingStrategy.TIMER_DRIVEN, period = "1 min")
public class ListS3 extends AbstractS3Processor implements VerifiableProcessor, BacklogReportingProcessor {

    public static final AllowableValue BY_TIMESTAMPS = new AllowableValue("timestamps", "Tracking Timestamps",
        "This strategy tracks the latest timestamp of listed entity to determine new/updated entities." +
            " Since it only tracks few timestamps, it can manage listing state efficiently." +
            " This strategy will not pick up any newly added or modified entity if their timestamps are older than the tracked latest timestamp." +
            " Also may miss files when multiple subdirectories are being written at the same time while listing is running.");

    public static final AllowableValue BY_ENTITIES = new AllowableValue("entities", "Tracking Entities",
        "This strategy tracks information of all the listed entities within the latest 'Entity Tracking Time Window' to determine new/updated entities." +
            " This strategy can pick entities having old timestamp that can be missed with 'Tracing Timestamps'." +
            " Works even when multiple subdirectories are being written at the same time while listing is running." +
            " However an additional DistributedMapCache controller service is required and more JVM heap memory is used." +
            " For more information on how the 'Entity Tracking Time Window' property works, see the description.");

    public static final AllowableValue NO_TRACKING = new AllowableValue("none", "No Tracking",
            "This strategy lists all entities without any tracking. The same entities will be listed each time" +
                    " this processor is scheduled. It is recommended to change the default run schedule value." +
                    " Any property that relates to the persisting state will be ignored.");

    public static final PropertyDescriptor LISTING_STRATEGY = new Builder()
        .name("Listing Strategy")
        .description("Specify how to determine new/updated entities. See each strategy descriptions for detail.")
        .required(true)
        .allowableValues(BY_TIMESTAMPS, BY_ENTITIES, NO_TRACKING)
        .defaultValue(BY_TIMESTAMPS.getValue())
        .build();

    public static final PropertyDescriptor TRACKING_STATE_CACHE = new PropertyDescriptor.Builder()
        .fromPropertyDescriptor(ListedEntityTracker.TRACKING_STATE_CACHE)
        .dependsOn(LISTING_STRATEGY, BY_ENTITIES)
        .required(true)
        .build();

    public static final PropertyDescriptor INITIAL_LISTING_TARGET = new PropertyDescriptor.Builder()
        .fromPropertyDescriptor(ListedEntityTracker.INITIAL_LISTING_TARGET)
        .dependsOn(LISTING_STRATEGY, BY_ENTITIES)
        .required(true)
        .build();

    public static final PropertyDescriptor TRACKING_TIME_WINDOW = new PropertyDescriptor.Builder()
        .fromPropertyDescriptor(ListedEntityTracker.TRACKING_TIME_WINDOW)
        .dependsOn(ListedEntityTracker.TRACKING_STATE_CACHE)
        .required(true)
        .build();

    public static final AllowableValue ENTITY_STATE_SINGLE_ENTRY = new AllowableValue("single-entry", "Single Cache Entry",
        "All tracked entities are held in JVM heap memory and stored together in one cache entry, which is read when the Processor starts" +
            " or becomes the Primary Node and is written after every listing. Memory use grows with the number of objects in the tracking window.");

    public static final AllowableValue ENTITY_STATE_ENTRY_PER_OBJECT = new AllowableValue("entry-per-object", "Cache Entry per Object",
        "Each listed object is stored in its own cache entry and looked up in the cache one page of the listing at a time, so JVM heap memory" +
            " does not grow with the number of tracked objects. The listing is committed every 'Listing Batch Size' objects, also when a Record Writer" +
            " is configured, and the objects of a batch are stored in the cache after the batch is committed. The cache must remove old entries by itself:" +
            " configure the cache service with a time to live that is longer than the 'Entity Tracking Time Window', for example the TTL of the Redis" +
            " Distributed Map Cache Client Service. Every run looks up every object in the tracking window, so the cache service should read many keys" +
            " in one request. The first listing covers the tracking window only.");

    public static final PropertyDescriptor ENTITY_TRACKING_STATE_STORAGE = new Builder()
        .name("Entity Tracking State Storage")
        .description("Specifies how the entities tracked by the 'Tracking Entities' strategy are stored in the cache.")
        .required(true)
        .allowableValues(ENTITY_STATE_SINGLE_ENTRY, ENTITY_STATE_ENTRY_PER_OBJECT)
        .defaultValue(ENTITY_STATE_SINGLE_ENTRY)
        .dependsOn(LISTING_STRATEGY, BY_ENTITIES)
        .build();

    public static final PropertyDescriptor PREVIOUS_DAYS = new Builder()
        .name("Previous Days to Check")
        .description("The number of previous days whose objects are also listed, for objects that are stored under the date of an earlier day." +
            " The 'Prefix' must contain one date in the format yyyyMMdd, for example logs/${now():format('yyyyMMdd')}/. Every run lists the Prefix," +
            " and then the prefix of one previous day: yesterday in the first run, two days ago in the next run, and so on, starting again after the" +
            " configured number of days. The next day is chosen when a run has finished, so a slow run delays a day but does not skip it, and a day" +
            " that could not be listed is tried again in the next run. All days share the tracked entities, so an object is not listed again when the" +
            " date changes. The 'Entity Tracking Time Window' applies to the last modification time of an object and not to the date in its prefix." +
            " Set to 0 to list the Prefix only.")
        .required(true)
        .addValidator(StandardValidators.createLongValidator(0, 30, true))
        .defaultValue("0")
        .dependsOn(LISTING_STRATEGY, BY_ENTITIES)
        .build();

    public static final PropertyDescriptor DELIMITER = new Builder()
            .name("Delimiter")
            .expressionLanguageSupported(ExpressionLanguageScope.NONE)
            .required(false)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .description("The string used to delimit directories within the bucket. Please consult the AWS documentation " +
                    "for the correct use of this field.")
            .build();

    public static final PropertyDescriptor PREFIX = new Builder()
            .name("Prefix")
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .required(false)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .description("The prefix used to filter the object list. Do not begin with a forward slash '/'. In most cases, it should end with a forward slash '/'.")
            .build();

    public static final PropertyDescriptor USE_VERSIONS = new Builder()
            .name("Use Versions")
            .expressionLanguageSupported(ExpressionLanguageScope.NONE)
            .required(true)
            .addValidator(StandardValidators.BOOLEAN_VALIDATOR)
            .allowableValues("true", "false")
            .defaultValue("false")
            .description("Specifies whether to use S3 versions, if applicable.  If false, only the latest version of each object will be returned.")
            .build();

    public static final PropertyDescriptor LIST_TYPE = new Builder()
            .name("List Type")
            .expressionLanguageSupported(ExpressionLanguageScope.NONE)
            .required(true)
            .addValidator(StandardValidators.INTEGER_VALIDATOR)
            .allowableValues(
                    new AllowableValue("1", "List Objects V1"),
                    new AllowableValue("2", "List Objects V2"))
            .defaultValue("1")
            .description("Specifies whether to use the original List Objects or the newer List Objects Version 2 endpoint.")
            .build();

    public static final PropertyDescriptor MIN_AGE = new Builder()
            .name("Minimum Object Age")
            .description("The minimum age that an S3 object must be in order to be considered; any object younger than this amount of time (according to last modification date) will be ignored")
            .required(true)
            .addValidator(StandardValidators.TIME_PERIOD_VALIDATOR)
            .defaultValue("0 sec")
            .build();

    public static final PropertyDescriptor MAX_AGE = new Builder()
            .name("Maximum Object Age")
            .description("The maximum age that an S3 object can be in order to be considered; any object older than this amount of time (according to last modification date) will be ignored")
            .required(false)
            .addValidator(StandardValidators.TIME_PERIOD_VALIDATOR)
            .addValidator(createMaxAgeValidator())
            .build();

    public static final PropertyDescriptor WRITE_OBJECT_TAGS = new Builder()
            .name("Write Object Tags")
            .description("If set to 'True', the tags associated with the S3 object will be written as FlowFile attributes")
            .required(true)
            .allowableValues("true", "false")
            .defaultValue("false")
            .build();

    public static final PropertyDescriptor REQUESTER_PAYS = new Builder()
            .name("Requester Pays")
            .required(true)
            .description("If true, indicates that the requester consents to pay any charges associated with listing "
                    + "the S3 bucket.  This sets the 'x-amz-request-payer' header to 'requester'.  Note that this "
                    + "setting is not applicable when 'Use Versions' is 'true'.")
            .addValidator(createRequesterPaysValidator())
            .allowableValues(
                new AllowableValue("true", "true", "Indicates that the requester consents to pay any charges associated with listing the S3 bucket."),
                new AllowableValue("false", "false", "Does not consent to pay requester charges for listing the S3 bucket."))
            .defaultValue("false")
            .build();

    public static final PropertyDescriptor WRITE_USER_METADATA = new Builder()
            .name("Write User Metadata")
            .description("If set to 'True', the user defined metadata associated with the S3 object will be added to FlowFile attributes/records")
            .required(true)
            .allowableValues("true", "false")
            .defaultValue("false")
            .build();

    public static final PropertyDescriptor RECORD_WRITER = new Builder()
        .name("Record Writer")
        .description("Specifies the Record Writer to use for creating the listing. If not specified, one FlowFile will be created for each entity that is listed. If the Record Writer is specified, " +
            "all entities will be written to a single FlowFile instead of adding attributes to individual FlowFiles.")
        .required(false)
        .identifiesControllerService(RecordSetWriterFactory.class)
        .build();

    static final PropertyDescriptor BATCH_SIZE = new Builder()
        .name("Listing Batch Size")
        .description("If not using a Record Writer, this property dictates how many S3 objects should be listed in a single batch. Once this number is reached, the FlowFiles that have been created " +
            "will be transferred out of the Processor. Setting this value lower may result in lower latency by sending out the FlowFiles before the complete listing has finished. However, it can " +
            "significantly reduce performance. Larger values may take more memory to store all of the information before sending the FlowFiles out. This property is ignored if using a Record " +
            "Writer, as one of the main benefits of the Record Writer is being able to emit the entire listing as a single FlowFile.")
        .required(false)
        .addValidator(StandardValidators.POSITIVE_INTEGER_VALIDATOR)
        .defaultValue("100")
        .build();

    public static final List<PropertyDescriptor> PROPERTY_DESCRIPTORS = List.of(
        BUCKET_WITHOUT_DEFAULT_VALUE,
        REGION,
        CUSTOM_REGION,
        AWS_CREDENTIALS_PROVIDER_SERVICE,
        LISTING_STRATEGY,
        TRACKING_STATE_CACHE,
        TRACKING_TIME_WINDOW,
        INITIAL_LISTING_TARGET,
        ENTITY_TRACKING_STATE_STORAGE,
        PREVIOUS_DAYS,
        RECORD_WRITER,
        MIN_AGE,
        MAX_AGE,
        BATCH_SIZE,
        WRITE_OBJECT_TAGS,
        WRITE_USER_METADATA,
        TIMEOUT,
        SSL_CONTEXT_SERVICE,
        ENDPOINT_OVERRIDE,
        USE_PATH_STYLE_ACCESS,
        PROXY_CONFIGURATION_SERVICE,
        DELIMITER,
        PREFIX,
        USE_VERSIONS,
        LIST_TYPE,
        REQUESTER_PAYS);

    public static final Set<Relationship> RELATIONSHIPS = Set.of(
            REL_SUCCESS
    );

    private static final Set<PropertyDescriptor> TRACKING_RESET_PROPERTY_DESCRIPTORS = Set.of(
            BUCKET_WITHOUT_DEFAULT_VALUE,
            REGION,
            CUSTOM_REGION,
            PREFIX,
            LISTING_STRATEGY,
            ENTITY_TRACKING_STATE_STORAGE
    );

    public static final String NULL_VERSION_ID = "null";

    // used by Tracking Entities with a cache entry per object
    private static final String PER_OBJECT_CACHE_KEY_PREFIX = "ListedEntity::";
    private static final int PER_OBJECT_CACHE_KEY_HASH_BYTES = 16;
    private static final int PER_OBJECT_BACKLOG_LOOKUP_SIZE = 1000;
    private static final Serializer<String> UTF8_SERIALIZER = (value, output) -> output.write(value.getBytes(StandardCharsets.UTF_8));
    private static final Deserializer<String> UTF8_DESERIALIZER = input -> input == null || input.length == 0 ? null : new String(input, StandardCharsets.UTF_8);

    // used by Tracking Entities with previous days: a date yyyyMMdd that is not part of a longer number
    private static final Pattern PREFIX_DATE_PATTERN = Pattern.compile("(?<!\\d)\\d{8}(?!\\d)");
    static final String LAST_PREVIOUS_DAY = "lastPreviousDay";

    public static final String CURRENT_TIMESTAMP = "currentTimestamp";
    public static final String CURRENT_KEY_PREFIX = "key-";

    // used by Tracking Timestamps tracking strategy
    private final AtomicReference<ListingSnapshot> listing = new AtomicReference<>(ListingSnapshot.empty());

    // used by Tracking Entities tracking strategy
    private volatile ListedEntityTracker<ListableEntityWrapper<ObjectVersion>> listedEntityTracker;

    private volatile boolean justElectedPrimaryNode = false;
    private volatile boolean resetTracking = false;

    private volatile Long minObjectAgeMilliseconds;
    private volatile Long maxObjectAgeMilliseconds;

    /**
     * The most recent moment at which {@link #getBacklog(ProcessContext)} observed that the bucket was fully
     * caught up. Held in memory for the JVM lifetime — preserved across stop/start cycles so that a stopped
     * Processor still reports its last-known caught-up moment, and surfaced on every subsequent backlog
     * response (including responses where the backlog has since grown back above zero). Reset only when the
     * JVM restarts.
     */
    private volatile Instant lastCaughtUpTimestamp;

    @OnPrimaryNodeStateChange
    public void onPrimaryNodeChange(final PrimaryNodeState newState) {
        justElectedPrimaryNode = (newState == PrimaryNodeState.ELECTED_PRIMARY_NODE);
    }

    @Override
    public void onPropertyModified(final PropertyDescriptor descriptor, final String oldValue, final String newValue) {
        if (isConfigurationRestored() && TRACKING_RESET_PROPERTY_DESCRIPTORS.contains(descriptor)) {
            resetTracking = true;
        }
    }

    @OnScheduled
    public void initTrackingStrategy(ProcessContext context) throws IOException {
        final String listingStrategy = context.getProperty(LISTING_STRATEGY).getValue();
        final boolean isTrackingTimestampsStrategy = BY_TIMESTAMPS.getValue().equals(listingStrategy);
        final boolean isTrackingEntityStrategy = BY_ENTITIES.getValue().equals(listingStrategy);

        if (resetTracking || !isTrackingTimestampsStrategy) {
            // Keep the position in the previous days, so that frequent restarts do not always begin with yesterday
            final String lastPreviousDay = isTrackingEntityStrategy && !resetTracking
                    ? context.getStateManager().getState(Scope.CLUSTER).get(LAST_PREVIOUS_DAY) : null;
            context.getStateManager().clear(Scope.CLUSTER);
            if (lastPreviousDay != null) {
                context.getStateManager().setState(Map.of(LAST_PREVIOUS_DAY, lastPreviousDay), Scope.CLUSTER);
            }
            listing.set(ListingSnapshot.empty());
        }

        if (listedEntityTracker != null && (resetTracking || !isTrackingEntityStrategy)) {
            try {
                listedEntityTracker.clearListedEntities();
                listedEntityTracker = null;
            } catch (IOException e) {
                throw new RuntimeException("Failed to reset previously listed entities", e);
            }
        }

        if (isTrackingEntityStrategy && listedEntityTracker == null) {
            listedEntityTracker = createListedEntityTracker();
        }

        resetTracking = false;
    }

    @OnScheduled
    public void initObjectAgeThresholds(final ProcessContext context) {
        minObjectAgeMilliseconds = context.getProperty(MIN_AGE).asTimePeriod(TimeUnit.MILLISECONDS);
        maxObjectAgeMilliseconds = context.getProperty(MAX_AGE) != null ? context.getProperty(MAX_AGE).asTimePeriod(TimeUnit.MILLISECONDS) : null;
    }

    @Override
    public void migrateProperties(PropertyConfiguration config) {
        super.migrateProperties(config);
        config.renameProperty("listing-strategy", LISTING_STRATEGY.getName());
        config.renameProperty("delimiter", DELIMITER.getName());
        config.renameProperty("prefix", PREFIX.getName());
        config.renameProperty("use-versions", USE_VERSIONS.getName());
        config.renameProperty("list-type", LIST_TYPE.getName());
        config.renameProperty("min-age", MIN_AGE.getName());
        config.renameProperty("max-age", MAX_AGE.getName());
        config.renameProperty("write-s3-object-tags", WRITE_OBJECT_TAGS.getName());
        config.renameProperty("requester-pays", REQUESTER_PAYS.getName());
        config.renameProperty("write-s3-user-metadata", WRITE_USER_METADATA.getName());
        config.renameProperty("record-writer", RECORD_WRITER.getName());
        config.renameProperty(ListedEntityTracker.OLD_TRACKING_STATE_CACHE_PROPERTY_NAME, TRACKING_STATE_CACHE.getName());
        config.renameProperty(ListedEntityTracker.OLD_TRACKING_TIME_WINDOW_PROPERTY_NAME, TRACKING_TIME_WINDOW.getName());
        config.renameProperty(ListedEntityTracker.OLD_INITIAL_LISTING_TARGET_PROPERTY_NAME, INITIAL_LISTING_TARGET.getName());
    }

    protected ListedEntityTracker<ListableEntityWrapper<ObjectVersion>> createListedEntityTracker() {
        return new ListedS3VersionSummaryTracker();
    }

    private static Validator createRequesterPaysValidator() {
        return (subject, input, context) -> {
            boolean requesterPays = Boolean.parseBoolean(input);
            boolean useVersions = context.getProperty(USE_VERSIONS).asBoolean();
            boolean valid = !requesterPays || !useVersions;
            return new ValidationResult.Builder()
                    .input(input)
                    .subject(subject)
                    .valid(valid)
                    .explanation(valid ? null : "'Requester Pays' cannot be used when listing object versions.")
                    .build();
        };
    }
    private static Validator createMaxAgeValidator() {
        return (subject, input, context) -> {
            Double  maxAge = input != null ? FormatUtils.getPreciseTimeDuration(input, TimeUnit.MILLISECONDS) : null;
            long minAge = context.getProperty(MIN_AGE).asTimePeriod(TimeUnit.MILLISECONDS);
            boolean valid = input != null && maxAge > minAge;
            return new ValidationResult.Builder()
                    .input(input)
                    .subject(subject)
                    .valid(valid)
                    .explanation(valid ? null : "'Maximum Age' must be greater than 'Minimum Age' ")
                    .build();
        };
    }

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return PROPERTY_DESCRIPTORS;
    }

    @Override
    protected Collection<ValidationResult> customValidate(final ValidationContext validationContext) {
        final List<ValidationResult> results = new ArrayList<>(super.customValidate(validationContext));
        final boolean entryPerObject = BY_ENTITIES.getValue().equals(validationContext.getProperty(LISTING_STRATEGY).getValue())
                && ENTITY_STATE_ENTRY_PER_OBJECT.getValue().equals(validationContext.getProperty(ENTITY_TRACKING_STATE_STORAGE).getValue());
        if (entryPerObject && ListedEntityTracker.INITIAL_LISTING_TARGET_ALL.getValue().equals(validationContext.getProperty(INITIAL_LISTING_TARGET).getValue())) {
            // Cache entries expire after the tracking window, so objects older than the window would be listed again on every run
            results.add(new ValidationResult.Builder()
                    .subject(INITIAL_LISTING_TARGET.getDisplayName())
                    .valid(false)
                    .explanation("'%s' requires '%s' to be '%s'".formatted(ENTITY_STATE_ENTRY_PER_OBJECT.getDisplayName(),
                            INITIAL_LISTING_TARGET.getDisplayName(), ListedEntityTracker.INITIAL_LISTING_TARGET_WINDOW.getDisplayName()))
                    .build());
        }

        if (BY_ENTITIES.getValue().equals(validationContext.getProperty(LISTING_STRATEGY).getValue())
                && validationContext.getProperty(PREVIOUS_DAYS).asInteger() > 0) {
            final String prefix = validationContext.getProperty(PREFIX).evaluateAttributeExpressions().getValue();
            try {
                getPreviousDayPrefix(prefix, 1);
            } catch (final IllegalArgumentException e) {
                results.add(new ValidationResult.Builder()
                        .subject(PREVIOUS_DAYS.getDisplayName())
                        .input(prefix)
                        .valid(false)
                        .explanation(e.getMessage())
                        .build());
            }
        }
        return results;
    }

    /**
     * Returns the prefix with its date moved back. The date is taken from the evaluated prefix and not from the clock, so the
     * prefixes of one run belong together even when the date changes during the run.
     */
    static String getPreviousDayPrefix(final String prefix, final int previousDay) {
        final Matcher matcher = PREFIX_DATE_PATTERN.matcher(prefix == null ? "" : prefix);
        if (!matcher.find()) {
            throw new IllegalArgumentException("the Prefix must contain a date in the format yyyyMMdd");
        }
        final LocalDate date;
        try {
            date = LocalDate.parse(matcher.group(), DateTimeFormatter.BASIC_ISO_DATE);
        } catch (final DateTimeException e) {
            throw new IllegalArgumentException("'%s' in the Prefix is not a date in the format yyyyMMdd".formatted(matcher.group()), e);
        }
        final int start = matcher.start();
        final int end = matcher.end();
        if (matcher.find()) {
            throw new IllegalArgumentException("the Prefix must contain only one date in the format yyyyMMdd");
        }
        return prefix.substring(0, start) + date.minusDays(previousDay).format(DateTimeFormatter.BASIC_ISO_DATE) + prefix.substring(end);
    }

    private static String getPrefix(final ProcessContext context) {
        return context.getProperty(PREFIX).evaluateAttributeExpressions().getValue();
    }

    private static boolean isEntryPerObjectStorage(final ProcessContext context) {
        return ENTITY_STATE_ENTRY_PER_OBJECT.getValue().equals(context.getProperty(ENTITY_TRACKING_STATE_STORAGE).getValue());
    }

    @Override
    public Set<Relationship> getRelationships() {
        return RELATIONSHIPS;
    }

    private Set<String> extractKeys(final StateMap stateMap) {
        Set<String> keys = new HashSet<>();
        for (Map.Entry<String, String>  entry : stateMap.toMap().entrySet()) {
            if (entry.getKey().startsWith(CURRENT_KEY_PREFIX)) {
                keys.add(entry.getValue());
            }
        }
        return keys;
    }

    private void restoreState(final ProcessSession session) throws IOException {
        final StateMap stateMap = session.getState(Scope.CLUSTER);
        if (stateMap.getStateVersion().isEmpty() || stateMap.get(CURRENT_TIMESTAMP) == null || stateMap.get(CURRENT_KEY_PREFIX + "0") == null) {
            forcefullyUpdateListing(0L, Collections.emptySet());
        } else {
            final long timestamp = Long.parseLong(stateMap.get(CURRENT_TIMESTAMP));
            final Set<String> keys = extractKeys(stateMap);
            forcefullyUpdateListing(timestamp, keys);
        }
    }

    private void updateListingIfNewer(final long timestamp, final Set<String> keys) {
        final ListingSnapshot updatedListing = new ListingSnapshot(timestamp, keys);
        listing.getAndUpdate(current -> current.getTimestamp() > timestamp ? current : updatedListing);
    }

    private void forcefullyUpdateListing(final long timestamp, final Set<String> keys) {
        final ListingSnapshot updatedListing = new ListingSnapshot(timestamp, keys);
        listing.set(updatedListing);
    }

    private void persistState(final ProcessSession session, final long timestamp, final Collection<String> keys) {
        final Map<String, String> state = new HashMap<>();
        state.put(CURRENT_TIMESTAMP, String.valueOf(timestamp));

        int i = 0;
        for (final String key : keys) {
            state.put(CURRENT_KEY_PREFIX + i, key);
            i++;
        }

        try {
            session.setState(state, Scope.CLUSTER);
        } catch (IOException ioe) {
            getLogger().error("Failed to save cluster-wide state. If NiFi is restarted, data duplication may occur", ioe);
        }
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) {
        final String listingStrategy = context.getProperty(LISTING_STRATEGY).getValue();

        if (BY_TIMESTAMPS.equals(listingStrategy)) {
            listByTrackingTimestamps(context, session);
        } else if (BY_ENTITIES.equals(listingStrategy)) {
            listByTrackingEntities(context, session);
        } else if (NO_TRACKING.equals(listingStrategy)) {
            listNoTracking(context, session);
        } else {
            throw new ProcessException("Unknown listing strategy: " + listingStrategy);
        }
    }

    /**
     * <p>
     *     Reports backlog against the configured S3 bucket. The two tracking strategies
     *     ({@link #BY_TIMESTAMPS} and {@link #BY_ENTITIES}) compare the configured state of the
     *     processor to the listing of the bucket and report the unprocessed objects as remaining
     *     work.
     * </p>
     *
     * <p>
     *     The {@link #NO_TRACKING} strategy is intentionally and unconditionally treated as
     *     {@link Backlog#caughtUp()}. In that mode the processor keeps no persistent state about
     *     which objects it has previously listed: every invocation re-lists the configured prefix
     *     from scratch and emits every matching object. There is therefore no notion of an
     *     "unprocessed set" that backlog could measure — the set is empty by definition, not by
     *     observation. Querying S3 to "verify" that fact would not produce different information,
     *     because any object the query found would, by definition, be emitted on the very next
     *     invocation and is not part of any backlog.
     * </p>
     *
     * <p>
     *     This is intentionally different from {@link #BY_TIMESTAMPS} and {@link #BY_ENTITIES},
     *     which do maintain "what has been listed" state in {@link Scope#CLUSTER cluster-scoped}
     *     state and where backlog has a meaningful definition (objects on the bucket whose
     *     identifiers/timestamps are not yet recorded in that state). Callers that want a Backlog
     *     derived from an actual bucket listing must configure one of those strategies.
     * </p>
     */
    @Override
    public Optional<Backlog> getBacklog(final ProcessContext context) throws BacklogReportingException {
        final String listingStrategy = context.getProperty(LISTING_STRATEGY).getValue();
        if (NO_TRACKING.getValue().equals(listingStrategy)) {
            // No Tracking has no "unprocessed" set by design; see the method javadoc for the rationale.
            final Backlog backlog = Backlog.caughtUp();
            getLogger().debug("Computed S3 backlog using {} strategy: {}", NO_TRACKING.getDisplayName(), backlog);
            return Optional.of(backlog);
        }

        final S3Client client;
        final String bucketName;
        try {
            client = getClient(context);
            bucketName = context.getProperty(BUCKET_WITHOUT_DEFAULT_VALUE).evaluateAttributeExpressions().getValue();
        } catch (final RuntimeException e) {
            throw new BacklogReportingException("Failed to create S3 client or resolve bucket name while reporting backlog", e);
        }

        final long currentTime = System.currentTimeMillis();
        final List<ObjectVersion> backlogCandidates;
        try {
            backlogCandidates = listBacklogCandidates(context, client, currentTime);
        } catch (final RuntimeException e) {
            throw new BacklogReportingException("Failed to list S3 bucket " + bucketName + " while reporting backlog", e);
        }

        final Backlog backlog;
        try {
            if (BY_TIMESTAMPS.getValue().equals(listingStrategy)) {
                backlog = getTimestampTrackingBacklog(context, backlogCandidates);
            } else if (BY_ENTITIES.getValue().equals(listingStrategy) && isEntryPerObjectStorage(context)) {
                backlog = getPerObjectTrackingBacklog(context, bucketName, currentTime, backlogCandidates);
            } else if (BY_ENTITIES.getValue().equals(listingStrategy)) {
                backlog = getEntityTrackingBacklog(context, client, bucketName, currentTime, backlogCandidates);
            } else {
                throw new BacklogReportingException("Unknown listing strategy: " + listingStrategy);
            }
        } catch (final IOException | RuntimeException e) {
            throw new BacklogReportingException("Failed to derive " + listingStrategy + " backlog for S3 bucket " + bucketName, e);
        }

        getLogger().debug("Computed S3 backlog using {} strategy: {}", listingStrategy, backlog);
        return Optional.of(backlog);
    }

    private void listNoTracking(ProcessContext context, ProcessSession session) {
        final S3Client client = getClient(context);

        S3BucketLister bucketLister = getS3BucketLister(context, client);

        final long startNanos = System.nanoTime();
        final long minAgeMilliseconds = context.getProperty(MIN_AGE).asTimePeriod(TimeUnit.MILLISECONDS);
        final Long maxAgeMilliseconds = context.getProperty(MAX_AGE) != null ? context.getProperty(MAX_AGE).asTimePeriod(TimeUnit.MILLISECONDS) : null;
        final long listingTimestamp = System.currentTimeMillis();

        final String region = getRegion(context).id();
        final String bucket = context.getProperty(BUCKET_WITHOUT_DEFAULT_VALUE).evaluateAttributeExpressions().getValue();
        final int batchSize = context.getProperty(BATCH_SIZE).asInteger();

        int listCount = 0;
        int totalListCount = 0;

        getLogger().trace("Start listing, listingTimestamp={}", listingTimestamp);

        final S3ObjectWriter writer;
        final RecordSetWriterFactory writerFactory = context.getProperty(RECORD_WRITER).asControllerService(RecordSetWriterFactory.class);
        if (writerFactory == null) {
            writer = new AttributeObjectWriter(session);
        } else {
            writer = new RecordObjectWriter(session, writerFactory, getLogger(), region);
        }

        try {
            writer.beginListing();

            do {
                final List<ObjectVersion> objectVersionList = bucketLister.listVersions();
                for (ObjectVersion objectVersion : objectVersionList) {
                    long lastModified = objectVersion.lastModified().toEpochMilli();
                    if ((maxAgeMilliseconds != null && (lastModified < (listingTimestamp - maxAgeMilliseconds)))
                            || lastModified > (listingTimestamp - minAgeMilliseconds)) {
                        continue;
                    }

                    getLogger().trace("Listed key={}, lastModified={}", objectVersion.key(), lastModified);

                    final Map<String, String> tagging = getTagging(context, client, bucket, objectVersion);

                    final Map<String, String> userMetadata = getUserMetadata(context, client, bucket, objectVersion);

                    // Write the entity to the listing
                    writer.addToListing(objectVersion, tagging, userMetadata, region, bucket);

                    listCount++;
                }
                bucketLister.setNextMarker();

                totalListCount += listCount;

                if (listCount >= batchSize && writer.isCheckpoint()) {
                    getLogger().info("Successfully listed {} new files from S3; routing to success", listCount);
                    session.commitAsync();
                }

                listCount = 0;
            } while (bucketLister.isTruncated());

            writer.finishListing();
        } catch (final Exception e) {
            getLogger().error("Failed to list contents of bucket", e);
            writer.finishListingExceptionally(e);
            session.rollback();
            context.yield();
            return;
        }

        final long listMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        getLogger().info("Successfully listed S3 bucket {} in {} millis", bucket, listMillis);

        if (totalListCount == 0) {
            getLogger().debug("No new objects in S3 bucket {} to list. Yielding.", bucket);
            context.yield();
        }
    }

    private void listByTrackingTimestamps(ProcessContext context, ProcessSession session) {
        try {
            restoreState(session);
        } catch (IOException ioe) {
            getLogger().error("Failed to restore processor state; yielding", ioe);
            context.yield();
            return;
        }

        final S3Client client = getClient(context);
        final S3BucketLister bucketLister = getS3BucketLister(context, client);
        final String region = getRegion(context).id();
        final String bucket = context.getProperty(BUCKET_WITHOUT_DEFAULT_VALUE).evaluateAttributeExpressions().getValue();
        final int batchSize = context.getProperty(BATCH_SIZE).asInteger();

        final ListingSnapshot currentListing = listing.get();
        final long startNanos = System.nanoTime();
        final long currentTimestamp = System.currentTimeMillis();
        final long listingTimestamp = currentListing.getTimestamp();
        final Set<String> currentKeys = currentListing.getKeys();
        int listCount = 0;
        int totalListCount = 0;
        long latestListedTimestampInThisCycle = listingTimestamp;

        final Set<String> listedKeys = new HashSet<>();
        getLogger().trace("Start listing, listingTimestamp={}, currentTimestamp={}, currentKeys={}", currentTimestamp, listingTimestamp, currentKeys);

        final S3ObjectWriter writer;
        final RecordSetWriterFactory writerFactory = context.getProperty(RECORD_WRITER).asControllerService(RecordSetWriterFactory.class);
        if (writerFactory == null) {
            writer = new AttributeObjectWriter(session);
        } else {
            writer = new RecordObjectWriter(session, writerFactory, getLogger(), region);
        }

        try {
            writer.beginListing();

            do {
                final List<ObjectVersion> objectVersionList = bucketLister.listVersions();
                for (ObjectVersion objectVersion : objectVersionList) {
                    final long lastModified = objectVersion.lastModified().toEpochMilli();
                    if (lastModified < listingTimestamp
                            || lastModified == listingTimestamp && currentKeys.contains(objectVersion.key())
                            || !includeObjectInListing(objectVersion, currentTimestamp)) {
                        continue;
                    }

                    getLogger().trace("Listed key={}, lastModified={}, currentKeys={}", objectVersion.key(), lastModified, currentKeys);

                    // Write the entity to the listing
                    final Map<String, String> tagging = getTagging(context, client, bucket, objectVersion);
                    final Map<String, String> userMetadata = getUserMetadata(context, client, bucket, objectVersion);
                    writer.addToListing(objectVersion, tagging, userMetadata, region, bucket);

                    // Track the latest lastModified timestamp and keys having that timestamp.
                    // NOTE: Amazon S3 lists objects in UTF-8 character encoding in lexicographical order. Not ordered by timestamps.
                    if (lastModified > latestListedTimestampInThisCycle) {
                        latestListedTimestampInThisCycle = lastModified;
                        listedKeys.clear();
                        listedKeys.add(objectVersion.key());

                    } else if (lastModified == latestListedTimestampInThisCycle) {
                        listedKeys.add(objectVersion.key());
                    }

                    listCount++;
                }

                bucketLister.setNextMarker();
                totalListCount += listCount;

                if (listCount >= batchSize && writer.isCheckpoint()) {
                    getLogger().info("Successfully listed {} new files from S3; routing to success", listCount);
                    session.commitAsync();
                }

                listCount = 0;
            } while (bucketLister.isTruncated());

            writer.finishListing();
        } catch (final Exception e) {
            getLogger().error("Failed to list contents of bucket", e);
            writer.finishListingExceptionally(e);
            session.rollback();
            context.yield();
            return;
        }

        final Set<String> updatedKeys = new HashSet<>();
        if (latestListedTimestampInThisCycle <= listingTimestamp) {
            updatedKeys.addAll(currentKeys);
        }
        updatedKeys.addAll(listedKeys);

        persistState(session, latestListedTimestampInThisCycle, updatedKeys);

        final long latestListed = latestListedTimestampInThisCycle;
        session.commitAsync(() -> {
            updateListingIfNewer(latestListed, updatedKeys);
        });

        final long listMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        getLogger().info("Successfully listed S3 bucket {} in {} millis", bucket, listMillis);

        if (totalListCount == 0) {
            getLogger().debug("No new objects in S3 bucket {} to list. Yielding.", bucket);
            context.yield();
        }
    }

    /**
     * Lists the prefix and then the prefix of one previous day, if configured. Each prefix is committed on its own, so a failure
     * while listing a previous day does not affect the objects already listed for the current day.
     */
    private void listByTrackingEntities(final ProcessContext context, final ProcessSession session) {
        final String prefix = getPrefix(context);
        final int previousDays = context.getProperty(PREVIOUS_DAYS).asInteger();
        if (!listByTrackingEntities(context, session, prefix) || previousDays == 0) {
            return;
        }

        final StateManager stateManager = context.getStateManager();
        final int previousDay;
        try {
            final String lastPreviousDay = stateManager.getState(Scope.CLUSTER).get(LAST_PREVIOUS_DAY);
            // Starts again with yesterday after the last day, also when the number of days was reduced
            previousDay = lastPreviousDay == null || Integer.parseInt(lastPreviousDay) >= previousDays ? 1 : Integer.parseInt(lastPreviousDay) + 1;
        } catch (final IOException e) {
            getLogger().error("Failed to read which previous day to list; it will be tried again in the next run", e);
            context.yield();
            return;
        }

        final String previousDayPrefix = getPreviousDayPrefix(prefix, previousDay);
        getLogger().debug("Listing previous day {} of {} with prefix {}", previousDay, previousDays, previousDayPrefix);
        if (!listByTrackingEntities(context, session, previousDayPrefix)) {
            return;
        }

        try {
            stateManager.setState(Map.of(LAST_PREVIOUS_DAY, String.valueOf(previousDay)), Scope.CLUSTER);
        } catch (final IOException e) {
            getLogger().error("Failed to store that previous day {} was listed; it will be listed again in the next run", previousDay, e);
        }
    }

    /**
     * Returns whether the prefix was listed completely. A failure is either reported by returning false or thrown.
     */
    private boolean listByTrackingEntities(final ProcessContext context, final ProcessSession session, final String prefix) {
        if (isEntryPerObjectStorage(context)) {
            return listByTrackingEntitiesPerObject(context, session, prefix);
        }

        listedEntityTracker.trackEntities(context, session, justElectedPrimaryNode, Scope.CLUSTER, minTimestampToList -> {
            final S3BucketLister bucketLister = getS3BucketLister(context, getClient(context), prefix);
            final long currentTime = System.currentTimeMillis();
            final ListedS3VersionSummaryTracker s3Tracker = (listedEntityTracker instanceof final ListedS3VersionSummaryTracker tracker) ? tracker : null;
            final List<ListableEntityWrapper<ObjectVersion>> listedEntities = new ArrayList<>();

            // S3 returns at most 1000 objects per request, so every page must be read. Stopping after the first page
            // would re-list the same already-tracked objects on every run and never reach the rest of the bucket.
            do {
                for (final ObjectVersion objectVersion : bucketLister.listVersions()) {
                    final long lastModified = objectVersion.lastModified().toEpochMilli();
                    if (lastModified < minTimestampToList || !includeObjectInListing(objectVersion, currentTime)) {
                        continue;
                    }

                    // Hold only new or changed objects, so memory does not grow with every object inside the tracking window
                    if (s3Tracker != null && !s3Tracker.isNewOrUpdatedEntity(getEntityIdentifier(objectVersion), lastModified, objectVersion.size())) {
                        continue;
                    }

                    listedEntities.add(new ListableEntityWrapper<>(
                            objectVersion,
                            ObjectVersion::key,
                            this::getEntityIdentifier,
                            ov -> ov.lastModified().toEpochMilli(),
                            ObjectVersion::size
                    ));
                }
                bucketLister.setNextMarker();
            } while (bucketLister.isTruncated());

            return listedEntities;
        }, null);

        justElectedPrimaryNode = false;
        return true;
    }

    /**
     * Tracking Entities with a cache entry per object: the cache is the only state. Each page of the listing is looked up in
     * the cache with one request, new or updated objects are written to the listing, and they are stored in the cache only after
     * their batch is committed. A failure before the commit stores nothing, so the objects are listed again on the next run.
     */
    private boolean listByTrackingEntitiesPerObject(final ProcessContext context, final ProcessSession session, final String prefix) {
        final DistributedMapCacheClient cache = context.getProperty(TRACKING_STATE_CACHE).asControllerService(DistributedMapCacheClient.class);
        final long trackingWindowMillis = context.getProperty(TRACKING_TIME_WINDOW).evaluateAttributeExpressions().asTimePeriod(TimeUnit.MILLISECONDS);
        final S3Client client = getClient(context);
        final S3BucketLister bucketLister = getS3BucketLister(context, client, prefix);
        final String region = getRegion(context).id();
        final String bucket = context.getProperty(BUCKET_WITHOUT_DEFAULT_VALUE).evaluateAttributeExpressions().getValue();
        final int batchSize = context.getProperty(BATCH_SIZE).asInteger();
        final long startNanos = System.nanoTime();
        final long currentTime = System.currentTimeMillis();
        final long minTimestampToList = currentTime - trackingWindowMillis;

        final S3ObjectWriter writer = createObjectWriter(context, session, region);
        // Cache entries of the objects written to the current batch, stored once the batch is committed
        final Map<String, String> batchEntries = new HashMap<>();
        long totalListCount = 0;

        try {
            writer.beginListing();
            do {
                final Map<String, ObjectVersion> candidates = new LinkedHashMap<>();
                for (final ObjectVersion objectVersion : bucketLister.listVersions()) {
                    final long lastModified = objectVersion.lastModified().toEpochMilli();
                    if (lastModified >= minTimestampToList && includeObjectInListing(objectVersion, currentTime)) {
                        candidates.put(getPerObjectCacheKey(bucket, objectVersion), objectVersion);
                    }
                }
                bucketLister.setNextMarker();

                if (!candidates.isEmpty()) {
                    final Map<String, String> trackedEntries = cache.subMap(candidates.keySet(), UTF8_SERIALIZER, UTF8_DESERIALIZER);
                    for (final Map.Entry<String, ObjectVersion> candidate : candidates.entrySet()) {
                        final ObjectVersion objectVersion = candidate.getValue();
                        if (!isNewOrUpdatedObject(trackedEntries == null ? null : trackedEntries.get(candidate.getKey()), objectVersion)) {
                            continue;
                        }

                        final Map<String, String> tagging = getTagging(context, client, bucket, objectVersion);
                        final Map<String, String> userMetadata = getUserMetadata(context, client, bucket, objectVersion);
                        writer.addToListing(objectVersion, tagging, userMetadata, region, bucket);
                        batchEntries.put(candidate.getKey(), toPerObjectCacheValue(objectVersion));
                    }
                }

                if (batchEntries.size() >= batchSize) {
                    getLogger().info("Successfully listed {} new files from S3; routing to success", batchEntries.size());
                    totalListCount += batchEntries.size();
                    writer.finishListing();
                    commitAndStoreListedObjects(session, cache, batchEntries);
                    batchEntries.clear();
                    writer.beginListing();
                }
            } while (bucketLister.isTruncated());

            writer.finishListing();
        } catch (final Exception e) {
            // Cleaning up can fail for the same reason, such as a full content repository: keep the original failure
            try {
                writer.finishListingExceptionally(e);
            } catch (final RuntimeException cleanupFailure) {
                e.addSuppressed(cleanupFailure);
            }
            getLogger().error("Failed to list contents of bucket", e);
            // The objects of the uncommitted batch are not in the cache, so the next run lists them again
            session.rollback();
            context.yield();
            return false;
        }

        totalListCount += batchEntries.size();
        commitAndStoreListedObjects(session, cache, batchEntries);

        final long listMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        getLogger().info("Successfully listed S3 bucket {} with prefix {} in {} millis", bucket, prefix, listMillis);

        if (totalListCount == 0) {
            getLogger().debug("No new objects in S3 bucket {} to list. Yielding.", bucket);
            context.yield();
        }
        return true;
    }

    private void commitAndStoreListedObjects(final ProcessSession session, final DistributedMapCacheClient cache, final Map<String, String> listedEntries) {
        final Map<String, String> committedEntries = new HashMap<>(listedEntries);
        // Store the objects only after their FlowFiles are committed: if storing fails, they are listed again, but none is skipped
        session.commitAsync(() -> {
            if (committedEntries.isEmpty()) {
                return;
            }
            try {
                cache.putAll(committedEntries, UTF8_SERIALIZER, UTF8_SERIALIZER);
            } catch (final IOException e) {
                throw new ProcessException("Failed to store %d listed objects in the cache; they will be listed again".formatted(committedEntries.size()), e);
            }
        });
    }

    private S3ObjectWriter createObjectWriter(final ProcessContext context, final ProcessSession session, final String region) {
        final RecordSetWriterFactory writerFactory = context.getProperty(RECORD_WRITER).asControllerService(RecordSetWriterFactory.class);
        return writerFactory == null ? new AttributeObjectWriter(session) : new RecordObjectWriter(session, writerFactory, getLogger(), region);
    }

    /**
     * The cache key holds a hash of the bucket and the entity identifier, so every key has the same short length however long the
     * S3 key is. A 128-bit hash makes a collision, which would skip an object, practically impossible.
     */
    private String getPerObjectCacheKey(final String bucket, final ObjectVersion objectVersion) {
        final MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (final NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not supported", e);
        }
        final byte[] hash = digest.digest((bucket + "/" + getEntityIdentifier(objectVersion)).getBytes(StandardCharsets.UTF_8));
        return PER_OBJECT_CACHE_KEY_PREFIX + getIdentifier() + "::"
                + Base64.getUrlEncoder().withoutPadding().encodeToString(Arrays.copyOf(hash, PER_OBJECT_CACHE_KEY_HASH_BYTES));
    }

    private static String toPerObjectCacheValue(final ObjectVersion objectVersion) {
        return objectVersion.lastModified().toEpochMilli() + ":" + objectVersion.size();
    }

    /**
     * Applies the rule of {@link ListedEntityTracker}: an object is listed when it is not tracked, when it is newer than the tracked
     * timestamp, or when its size differs from the tracked size. An entry that cannot be read is treated as not tracked.
     */
    private static boolean isNewOrUpdatedObject(final String trackedValue, final ObjectVersion objectVersion) {
        if (trackedValue == null) {
            return true;
        }
        try {
            final int separator = trackedValue.indexOf(':');
            final long trackedTimestamp = Long.parseLong(trackedValue.substring(0, separator));
            final long trackedSize = Long.parseLong(trackedValue.substring(separator + 1));
            return objectVersion.lastModified().toEpochMilli() > trackedTimestamp || objectVersion.size() != trackedSize;
        } catch (final RuntimeException e) {
            return true;
        }
    }

    private Backlog getPerObjectTrackingBacklog(final ProcessContext context, final String bucketName, final long currentTime,
                                                final List<ObjectVersion> backlogCandidates) throws IOException {
        final DistributedMapCacheClient cache = context.getProperty(TRACKING_STATE_CACHE).asControllerService(DistributedMapCacheClient.class);
        final long trackingWindowMilliseconds = context.getProperty(TRACKING_TIME_WINDOW).evaluateAttributeExpressions().asTimePeriod(TimeUnit.MILLISECONDS);
        final long minimumTrackedTimestamp = currentTime - trackingWindowMilliseconds;

        long backlogObjectCount = 0L;
        final Map<String, ObjectVersion> lookup = new HashMap<>();
        for (final ObjectVersion objectVersion : backlogCandidates) {
            if (objectVersion.lastModified().toEpochMilli() < minimumTrackedTimestamp) {
                continue;
            }
            lookup.put(getPerObjectCacheKey(bucketName, objectVersion), objectVersion);
            if (lookup.size() >= PER_OBJECT_BACKLOG_LOOKUP_SIZE) {
                backlogObjectCount += countNewOrUpdatedObjects(cache, lookup);
                lookup.clear();
            }
        }
        backlogObjectCount += countNewOrUpdatedObjects(cache, lookup);

        return buildBacklog(backlogObjectCount, Precision.EXACT);
    }

    private static long countNewOrUpdatedObjects(final DistributedMapCacheClient cache, final Map<String, ObjectVersion> lookup) throws IOException {
        if (lookup.isEmpty()) {
            return 0L;
        }
        final Map<String, String> trackedEntries = cache.subMap(lookup.keySet(), UTF8_SERIALIZER, UTF8_DESERIALIZER);
        return lookup.entrySet().stream()
                .filter(entry -> isNewOrUpdatedObject(trackedEntries == null ? null : trackedEntries.get(entry.getKey()), entry.getValue()))
                .count();
    }

    private Backlog getTimestampTrackingBacklog(final ProcessContext context, final List<ObjectVersion> backlogCandidates) throws IOException {
        final StateMap stateMap = context.getStateManager().getState(Scope.CLUSTER);
        if (stateMap.getStateVersion().isEmpty() || stateMap.get(CURRENT_TIMESTAMP) == null || stateMap.get(CURRENT_KEY_PREFIX + "0") == null) {
            getLogger().debug("No timestamp tracking state recorded; every S3 object that satisfies the listing filters is unread, so the backlog equals the candidate count");
            return buildBacklog(backlogCandidates.size(), Precision.EXACT);
        }

        final long currentTimestamp = Long.parseLong(stateMap.get(CURRENT_TIMESTAMP));
        final Set<String> currentKeys = extractKeys(stateMap);

        long backlogObjectCount = 0L;
        for (final ObjectVersion objectVersion : backlogCandidates) {
            final long lastModified = objectVersion.lastModified().toEpochMilli();
            if (lastModified < currentTimestamp || (lastModified == currentTimestamp && currentKeys.contains(objectVersion.key()))) {
                continue;
            }

            backlogObjectCount++;
        }

        return buildBacklog(backlogObjectCount, Precision.EXACT);
    }

    private Backlog getEntityTrackingBacklog(final ProcessContext context, final S3Client client, final String bucketName, final long currentTime, final List<ObjectVersion> backlogCandidates) {
        final ListedS3VersionSummaryTracker s3Tracker = (listedEntityTracker instanceof final ListedS3VersionSummaryTracker tracker) ? tracker : null;
        if (s3Tracker == null || !s3Tracker.hasTrackedEntities()) {
            return buildBacklog(backlogCandidates.size(), Precision.EXACT);
        }

        final long trackingWindowMilliseconds = context.getProperty(TRACKING_TIME_WINDOW).evaluateAttributeExpressions().asTimePeriod(TimeUnit.MILLISECONDS);
        final long minimumTrackedTimestamp = currentTime - trackingWindowMilliseconds;
        long backlogObjectCount = 0L;
        for (final ObjectVersion objectVersion : backlogCandidates) {
            final long lastModified = objectVersion.lastModified().toEpochMilli();
            if (lastModified < minimumTrackedTimestamp) {
                continue;
            }

            final String entityIdentifier = getEntityIdentifier(objectVersion);
            if (s3Tracker.isNewOrUpdatedEntity(entityIdentifier, lastModified, objectVersion.size())) {
                backlogObjectCount++;
            }
        }

        return buildBacklog(backlogObjectCount, Precision.EXACT);
    }

    /**
     * Builds a {@link Backlog} from a freshly-computed object count. When the count is zero the
     * remembered {@link #lastCaughtUpTimestamp} is refreshed to "now". The remembered timestamp — whether
     * just-refreshed or carried over from an earlier caught-up moment — is always attached to the result so
     * that a non-zero backlog still surfaces "the last time this Processor was caught up".
     */
    private Backlog buildBacklog(final long backlogObjectCount, final Precision precision) {
        if (backlogObjectCount == 0L) {
            lastCaughtUpTimestamp = Instant.now();
        }

        final Backlog.Builder backlogBuilder = Backlog.builder()
                .flowFiles(backlogObjectCount)
                .precision(precision);

        final Instant rememberedCaughtUp = lastCaughtUpTimestamp;
        if (rememberedCaughtUp != null) {
            backlogBuilder.lastCaughtUp(rememberedCaughtUp);
        }

        return backlogBuilder.build();
    }

    /**
     * Identifies a tracked entity, or a backlog candidate, by S3 key and version ID. When Use Versions is enabled, {@code
     * objectVersion} comes from {@link S3VersionBucketLister}, which always populates a version ID: either
     * a real version ID for a versioned bucket, or the literal string {@code "null"} that S3 assigns to
     * objects in a bucket that has never had versioning enabled. When Use Versions is disabled, {@code
     * objectVersion} is synthesized from a plain object listing that carries no version information, so
     * the version ID is absent from the resulting identifier.
     */
    private String getEntityIdentifier(final ObjectVersion objectVersion) {
        return objectVersion.key() + "_" + objectVersion.versionId();
    }

    private List<ObjectVersion> listBacklogCandidates(final ProcessContext context, final S3Client client, final long currentTime) {
        // Use the same S3BucketLister abstraction the normal onTrigger path uses, so backlog
        // reporting sees the same objects/versions the processor would actually emit. This honors
        // both Use Versions (which switches to ListObjectVersions and therefore surfaces
        // non-current versions) and List Type (1 vs 2, which selects ListObjects vs ListObjectsV2).
        // Reporting backlog from a hard-coded ListObjectsV2 would otherwise under-count work in a
        // versioned bucket because it would ignore non-current versions the processor can still emit.
        final String currentPrefix = getPrefix(context);
        final List<String> prefixes = new ArrayList<>();
        prefixes.add(currentPrefix);
        if (BY_ENTITIES.getValue().equals(context.getProperty(LISTING_STRATEGY).getValue())) {
            for (int previousDay = 1; previousDay <= context.getProperty(PREVIOUS_DAYS).asInteger(); previousDay++) {
                prefixes.add(getPreviousDayPrefix(currentPrefix, previousDay));
            }
        }

        final List<ObjectVersion> matchingObjects = new ArrayList<>();
        for (final String prefix : prefixes) {
            final S3BucketLister bucketLister = getS3BucketLister(context, client, prefix);
            do {
                final List<ObjectVersion> page = bucketLister.listVersions();
                for (final ObjectVersion objectVersion : page) {
                    if (includeObjectInListing(objectVersion, currentTime)) {
                        matchingObjects.add(objectVersion);
                    }
                }
                bucketLister.setNextMarker();
            } while (bucketLister.isTruncated());
        }

        return matchingObjects;
    }

    private class ListedS3VersionSummaryTracker extends ListedEntityTracker<ListableEntityWrapper<ObjectVersion>> {
        public ListedS3VersionSummaryTracker() {
            super(getIdentifier(), getLogger(), RecordObjectWriter.RECORD_SCHEMA);
        }

        boolean hasTrackedEntities() {
            return alreadyListedEntities != null && !alreadyListedEntities.isEmpty();
        }

        /**
         * Determines whether an object is new or updated for the Tracking Entities strategy, applying the same rule
         * {@link ListedEntityTracker}'s {@code trackEntities} uses: an object is unprocessed work when it has never
         * been tracked, when its last-modified timestamp is newer than the tracked timestamp, or when its size differs
         * from the tracked size. This catches an object that was already tracked but has since been overwritten in
         * place with a new timestamp or size, which the running processor would re-list and re-emit. The listing uses
         * it to hold only new or updated objects while paging, and backlog reporting uses it to count them. The
         * timestamp and size come from the object listing that already enumerated the candidate, so no additional S3
         * request is made.
         */
        boolean isNewOrUpdatedEntity(final String entityIdentifier, final long lastModifiedTimestamp, final long size) {
            if (alreadyListedEntities == null) {
                return true;
            }

            final ListedEntity alreadyListedEntity = alreadyListedEntities.get(entityIdentifier);
            if (alreadyListedEntity == null) {
                return true;
            }

            if (lastModifiedTimestamp > alreadyListedEntity.getTimestamp()) {
                return true;
            }

            return size != alreadyListedEntity.getSize();
        }

        @Override
        protected void createRecordsForEntities(
            ProcessContext context,
            ProcessSession session,
            List<ListableEntityWrapper<ObjectVersion>> updatedEntities
        ) {
            publishListing(context, session, updatedEntities);
        }

        @Override
        protected void createFlowFilesForEntities(
            ProcessContext context,
            ProcessSession session,
            List<ListableEntityWrapper<ObjectVersion>> updatedEntities,
            Function<ListableEntityWrapper<ObjectVersion>, Map<String, String>> createAttributes
        ) {
            publishListing(context, session, updatedEntities);
        }

        private void publishListing(ProcessContext context, ProcessSession session, List<ListableEntityWrapper<ObjectVersion>> updatedEntities) {
            final String region = getRegion(context).id();
            final S3ObjectWriter writer;
            final RecordSetWriterFactory writerFactory = context.getProperty(RECORD_WRITER).asControllerService(RecordSetWriterFactory.class);
            if (writerFactory == null) {
                writer = new AttributeObjectWriter(session);
            } else {
                writer = new RecordObjectWriter(session, writerFactory, getLogger(), region);
            }

            try {
                writer.beginListing();
                final int batchSize = context.getProperty(BATCH_SIZE).asInteger();

                int listCount = 0;
                for (ListableEntityWrapper<ObjectVersion> updatedEntity : updatedEntities) {
                    ObjectVersion objectVersion = updatedEntity.getRawEntity();

                    final S3Client client = getClient(context);
                    final String bucket = context.getProperty(BUCKET_WITHOUT_DEFAULT_VALUE).evaluateAttributeExpressions().getValue();
                    final Map<String, String> tagging = getTagging(context, client, bucket, objectVersion);
                    final Map<String, String> userMetadata = getUserMetadata(context, client, bucket, objectVersion);
                    writer.addToListing(objectVersion, tagging, userMetadata, region, bucket);

                    listCount++;

                    if (listCount >= batchSize && writer.isCheckpoint()) {
                        getLogger().info("Successfully listed {} new files from S3; routing to success", listCount);
                        session.commitAsync();
                        listCount = 0;
                    }

                    final ListedEntity listedEntity = new ListedEntity(updatedEntity.getTimestamp(), updatedEntity.getSize());
                    alreadyListedEntities.put(updatedEntity.getIdentifier(), listedEntity);
                }

                writer.finishListing();
            } catch (final Exception e) {
                // Cleaning up can fail for the same reason, such as a full content repository: keep the original failure
                try {
                    writer.finishListingExceptionally(e);
                } catch (final RuntimeException cleanupFailure) {
                    e.addSuppressed(cleanupFailure);
                }
                // Throwing makes trackEntities discard the in-memory state, so entities written before the failure are not
                // persisted as listed although their FlowFiles are rolled back
                throw new ProcessException("Failed to list contents of bucket", e);
            }
        }

        @Override
        public void trackEntities(final ProcessContext context, final ProcessSession session, final boolean justElectedPrimaryNode, final Scope scope,
                                  final Function<Long, Collection<ListableEntityWrapper<ObjectVersion>>> listEntities,
                                  final Function<ListableEntityWrapper<ObjectVersion>, Map<String, String>> createAttributes) {
            try {
                super.trackEntities(context, session, justElectedPrimaryNode, scope, listEntities, createAttributes);
            } catch (final RuntimeException | Error e) {
                // The session was not committed: a failed commit is rethrown, while a failure after a successful commit, such as
                // persisting to the cache, is only logged by the session. Entities may already be recorded as listed in memory
                // without their FlowFiles, so discard that state and restore the last persisted state from the cache on the next
                // run. Objects committed in earlier batches of this run may be listed again, but no object is skipped.
                // Errors such as OutOfMemoryError while writing or committing a batch leave the same state behind.
                alreadyListedEntities = null;
                throw e;
            }
        }
    }

    private Map<String, String> getTagging(ProcessContext context, S3Client client, String bucket, ObjectVersion objectVersion) {
        Map<String, String> tagging = null;
        if (context.getProperty(WRITE_OBJECT_TAGS).asBoolean()) {
            try {
                final GetObjectTaggingResponse taggingResponse = client.getObjectTagging(GetObjectTaggingRequest.builder()
                        .bucket(bucket)
                        .key(objectVersion.key())
                        .build());

                tagging = taggingResponse.tagSet().stream()
                        .collect(Collectors.toMap(Tag::key, Tag::value));
            } catch (final Exception e) {
                getLogger().warn("Failed to obtain Object Tags for S3 Object {} in bucket {}. Will list S3 Object without the object tags",
                        objectVersion.key(), bucket, e);
            }
        }
        return tagging;
    }

    private Map<String, String> getUserMetadata(ProcessContext context, S3Client client, String bucket, ObjectVersion objectVersion) {
        Map<String, String> userMetadata = null;
        if (context.getProperty(WRITE_USER_METADATA).asBoolean()) {
            try {
                final HeadObjectResponse headResponse = client.headObject(HeadObjectRequest.builder()
                        .bucket(bucket)
                        .key(objectVersion.key())
                        .build());

                userMetadata = headResponse.metadata();
            } catch (final Exception e) {
                getLogger().warn("Failed to obtain User Metadata for S3 Object {} in bucket {}. Will list S3 Object without the user metadata",
                        objectVersion.key(), bucket, e);
            }
        }
        return userMetadata;
    }

    private S3BucketLister getS3BucketLister(ProcessContext context, S3Client client) {
        return getS3BucketLister(context, client, getPrefix(context));
    }

    private S3BucketLister getS3BucketLister(final ProcessContext context, final S3Client client, final String prefix) {
        final boolean requesterPays = context.getProperty(REQUESTER_PAYS).asBoolean();
        final boolean useVersions = context.getProperty(USE_VERSIONS).asBoolean();

        final String bucket = context.getProperty(BUCKET_WITHOUT_DEFAULT_VALUE).evaluateAttributeExpressions().getValue();
        final String delimiter = context.getProperty(DELIMITER).getValue();
        final int listType = context.getProperty(LIST_TYPE).asInteger();

        final S3BucketLister bucketLister = useVersions
                ? new S3VersionBucketLister(client)
                : listType == 2
                ? new S3ObjectBucketListerVersion2(client)
                : new S3ObjectBucketLister(client);

        bucketLister.setBucketName(bucket);
        bucketLister.setRequesterPays(requesterPays);

        if (delimiter != null && !delimiter.isEmpty()) {
            bucketLister.setDelimiter(delimiter);
        }
        if (prefix != null && !prefix.isEmpty()) {
            bucketLister.setPrefix(prefix);
        }
        return bucketLister;
    }

    private interface S3BucketLister {
        void setBucketName(String bucketName);
        void setPrefix(String prefix);
        void setDelimiter(String delimiter);
        void setRequesterPays(boolean requesterPays);
        // Versions have a superset of the fields that Objects have, so we'll use
        // them as a common interface
        List<ObjectVersion> listVersions();
        void setNextMarker();
        boolean isTruncated();
    }

    public static class S3ObjectBucketLister implements S3BucketLister {
        private final S3Client client;
        private ListObjectsRequest.Builder listObjectsRequestBuilder;
        private ListObjectsResponse listObjectsResponse;

        public S3ObjectBucketLister(S3Client client) {
            this.client = client;
        }

        @Override
        public void setBucketName(String bucketName) {
            listObjectsRequestBuilder = ListObjectsRequest.builder().bucket(bucketName);
        }

        @Override
        public void setPrefix(String prefix) {
            listObjectsRequestBuilder.prefix(prefix);
        }

        @Override
        public void setDelimiter(String delimiter) {
            listObjectsRequestBuilder.delimiter(delimiter);
        }

        @Override
        public void setRequesterPays(boolean requesterPays) {
            listObjectsRequestBuilder.requestPayer(getRequestPayer(requesterPays));
        }

        @Override
        public List<ObjectVersion> listVersions() {
            listObjectsResponse = client.listObjects(listObjectsRequestBuilder.build());
            return listObjectsResponse.contents().stream()
                    .map(ListS3::s3ObjectToObjectVersion)
                    .toList();
        }

        @Override
        public void setNextMarker() {
            final String nextMarker = listObjectsResponse.nextMarker();
            if (nextMarker != null) {
                listObjectsRequestBuilder.marker(nextMarker);
            } else {
                final List<S3Object> contents = listObjectsResponse.contents();
                if (!contents.isEmpty()) {
                    listObjectsRequestBuilder.marker(contents.get(contents.size() - 1).key());
                }
            }
        }

        @Override
        public boolean isTruncated() {
            return listObjectsResponse != null && listObjectsResponse.isTruncated();
        }
    }

    public static class S3ObjectBucketListerVersion2 implements S3BucketLister {
        private final S3Client client;
        private ListObjectsV2Request.Builder listObjectsRequestBuilder;
        private ListObjectsV2Response listObjectsResponse;

        public S3ObjectBucketListerVersion2(S3Client client) {
            this.client = client;
        }

        @Override
        public void setBucketName(String bucketName) {
            listObjectsRequestBuilder = ListObjectsV2Request.builder().bucket(bucketName);
        }

        @Override
        public void setPrefix(String prefix) {
            listObjectsRequestBuilder.prefix(prefix);
        }

        @Override
        public void setDelimiter(String delimiter) {
            listObjectsRequestBuilder.delimiter(delimiter);
        }

        @Override
        public void setRequesterPays(boolean requesterPays) {
            listObjectsRequestBuilder.requestPayer(getRequestPayer(requesterPays));
        }

        @Override
        public List<ObjectVersion> listVersions() {
            listObjectsResponse = client.listObjectsV2(listObjectsRequestBuilder.build());
            return listObjectsResponse.contents().stream()
                    .map(ListS3::s3ObjectToObjectVersion)
                    .toList();
        }

        @Override
        public void setNextMarker() {
            listObjectsRequestBuilder.continuationToken(listObjectsResponse.nextContinuationToken());
        }

        @Override
        public boolean isTruncated() {
            return listObjectsResponse != null && listObjectsResponse.isTruncated();
        }
    }

    public static class S3VersionBucketLister implements S3BucketLister {
        private final S3Client client;
        private ListObjectVersionsRequest.Builder listVersionsRequestBuilder;
        private ListObjectVersionsResponse listVersionsResponse;

        public S3VersionBucketLister(S3Client client) {
            this.client = client;
        }

        @Override
        public void setBucketName(String bucketName) {
            listVersionsRequestBuilder = ListObjectVersionsRequest.builder().bucket(bucketName);
        }

        @Override
        public void setPrefix(String prefix) {
            listVersionsRequestBuilder.prefix(prefix);
        }

        @Override
        public void setDelimiter(String delimiter) {
            listVersionsRequestBuilder.delimiter(delimiter);
        }

        @Override
        public void setRequesterPays(boolean requesterPays) {
            listVersionsRequestBuilder.requestPayer(getRequestPayer(requesterPays));
        }

        @Override
        public List<ObjectVersion> listVersions() {
            listVersionsResponse = client.listObjectVersions(listVersionsRequestBuilder.build());
            return listVersionsResponse.versions();
        }

        @Override
        public void setNextMarker() {
            listVersionsRequestBuilder.keyMarker(listVersionsResponse.nextKeyMarker());
            listVersionsRequestBuilder.versionIdMarker(listVersionsResponse.nextVersionIdMarker());
        }

        @Override
        public boolean isTruncated() {
            return listVersionsResponse != null && listVersionsResponse.isTruncated();
        }
    }

    interface S3ObjectWriter {
        void beginListing() throws IOException, SchemaNotFoundException;

        void addToListing(ObjectVersion objectVersion, Map<String, String> tagging, Map<String, String> userMetadata, String region, String bucket) throws IOException;

        void finishListing() throws IOException;

        void finishListingExceptionally(Exception cause);

        boolean isCheckpoint();
    }

    static class RecordObjectWriter implements S3ObjectWriter {
        private static final RecordSchema RECORD_SCHEMA;

        private static final String KEY = "key";
        private static final String BUCKET = "bucket";
        private static final String OWNER = "owner";
        private static final String ETAG = "etag";
        private static final String LAST_MODIFIED = "lastModified";
        private static final String SIZE = "size";
        private static final String STORAGE_CLASS = "storageClass";
        private static final String IS_LATEST = "latest";
        private static final String VERSION_ID = "versionId";
        private static final String TAGS = "tags";
        private static final String USER_METADATA = "userMetadata";

        static {
            final List<RecordField> fields = new ArrayList<>();
            fields.add(new RecordField(KEY, RecordFieldType.STRING.getDataType(), false));
            fields.add(new RecordField(BUCKET, RecordFieldType.STRING.getDataType(), false));
            fields.add(new RecordField(OWNER, RecordFieldType.STRING.getDataType(), true));
            fields.add(new RecordField(ETAG, RecordFieldType.STRING.getDataType(), false));
            fields.add(new RecordField(LAST_MODIFIED, RecordFieldType.TIMESTAMP.getDataType(), false));
            fields.add(new RecordField(SIZE, RecordFieldType.LONG.getDataType(), false));
            fields.add(new RecordField(STORAGE_CLASS, RecordFieldType.STRING.getDataType(), false));
            fields.add(new RecordField(IS_LATEST, RecordFieldType.BOOLEAN.getDataType(), false));
            fields.add(new RecordField(VERSION_ID, RecordFieldType.STRING.getDataType(), true));
            fields.add(new RecordField(TAGS, RecordFieldType.MAP.getMapDataType(RecordFieldType.STRING.getDataType()), true));
            fields.add(new RecordField(USER_METADATA, RecordFieldType.MAP.getMapDataType(RecordFieldType.STRING.getDataType()), true));

            RECORD_SCHEMA = new SimpleRecordSchema(fields);
        }

        private final ProcessSession session;
        private final RecordSetWriterFactory writerFactory;
        private final ComponentLog logger;
        private final String region;
        private RecordSetWriter recordWriter;
        private FlowFile flowFile;

        public RecordObjectWriter(final ProcessSession session, final RecordSetWriterFactory writerFactory, final ComponentLog logger, final String region) {
            this.session = session;
            this.writerFactory = writerFactory;
            this.logger = logger;
            this.region = region;
        }

        @Override
        public void beginListing() throws IOException, SchemaNotFoundException {
            flowFile = session.create();

            final OutputStream out = session.write(flowFile);
            recordWriter = writerFactory.createWriter(logger, RECORD_SCHEMA, out, flowFile);
            recordWriter.beginRecordSet();
        }

        @Override
        public void addToListing(final ObjectVersion objectVersion, final Map<String, String> tagging, final Map<String, String> userMetadata, String region, String bucket) throws IOException {
            recordWriter.write(createRecordForListing(objectVersion, tagging, userMetadata, bucket));
        }

        @Override
        public void finishListing() throws IOException {
            final WriteResult writeResult = recordWriter.finishRecordSet();
            recordWriter.close();

            if (writeResult.getRecordCount() == 0) {
                session.remove(flowFile);
            } else {
                final Map<String, String> attributes = new HashMap<>(writeResult.getAttributes());
                attributes.put("record.count", String.valueOf(writeResult.getRecordCount()));
                attributes.put("s3.region", region);
                flowFile = session.putAllAttributes(flowFile, attributes);

                session.transfer(flowFile, REL_SUCCESS);
            }
        }

        @Override
        public void finishListingExceptionally(final Exception cause) {
            try {
                recordWriter.close();
            } catch (IOException e) {
                logger.error("Failed to write listing as Records", e);
            }

            session.remove(flowFile);
        }

        @Override
        public boolean isCheckpoint() {
            return false;
        }

        private Record createRecordForListing(final ObjectVersion objectVersion, final Map<String, String> tagging, final Map<String, String> userMetadata, String bucket) {
            final Map<String, Object> values = new HashMap<>();
            values.put(KEY, objectVersion.key());
            values.put(BUCKET, bucket);

            if (objectVersion.owner() != null) { // We may not have permission to read the owner
                values.put(OWNER, objectVersion.owner().id());
            }

            values.put(ETAG, sanitizeETag(objectVersion.eTag()));
            values.put(LAST_MODIFIED, String.valueOf(objectVersion.lastModified().toEpochMilli()));
            values.put(SIZE, objectVersion.size());
            values.put(STORAGE_CLASS, objectVersion.storageClassAsString());
            values.put(IS_LATEST, objectVersion.isLatest());
            final String versionId = objectVersion.versionId();
            if (versionId != null && !versionId.equals(NULL_VERSION_ID)) {
                values.put(VERSION_ID, versionId);
            }

            if (tagging != null) {
                values.put(TAGS, tagging);
            }

            if (userMetadata != null) {
                values.put(USER_METADATA, userMetadata);
            }

            return new MapRecord(RECORD_SCHEMA, values);
        }
    }

    static class AttributeObjectWriter implements S3ObjectWriter {
        private final ProcessSession session;

        public AttributeObjectWriter(final ProcessSession session) {
            this.session = session;
        }

        @Override
        public void beginListing() {
        }

        @Override
        public void addToListing(final ObjectVersion objectVersion, final Map<String, String> tagging, final Map<String, String> userMetadata, final String region, String bucket) {
            // Create the attributes
            final Map<String, String> attributes = new HashMap<>();
            attributes.put(CoreAttributes.FILENAME.key(), objectVersion.key());
            attributes.put("s3.bucket", bucket);
            attributes.put("s3.region", region);

            if (objectVersion.owner() != null) { // We may not have permission to read the owner
                attributes.put("s3.owner", objectVersion.owner().id());
            }

            attributes.put("s3.etag", sanitizeETag(objectVersion.eTag()));
            attributes.put("s3.lastModified", String.valueOf(objectVersion.lastModified().toEpochMilli()));
            attributes.put("s3.length", String.valueOf(objectVersion.size()));
            attributes.put("s3.storeClass", objectVersion.storageClassAsString());
            attributes.put("s3.isLatest", String.valueOf(objectVersion.isLatest()));

            final String versionId = objectVersion.versionId();
            if (versionId != null && !versionId.equals(NULL_VERSION_ID)) {
                attributes.put("s3.version", versionId);
            }

            if (tagging != null) {
                tagging.forEach((key, value) -> attributes.put("s3.tag." + key, value));
            }

            if (userMetadata != null) {
                userMetadata.forEach((key, value) -> attributes.put("s3.user.metadata." + key, value));
            }

            // Create the flowfile
            FlowFile flowFile = session.create();
            flowFile = session.putAllAttributes(flowFile, attributes);
            session.transfer(flowFile, REL_SUCCESS);
        }

        @Override
        public void finishListing() {
        }

        @Override
        public void finishListingExceptionally(final Exception cause) {
        }

        @Override
        public boolean isCheckpoint() {
            return true;
        }
    }

    static class ListingSnapshot {
        private final long timestamp;
        private final Set<String> keys;

        public ListingSnapshot(final long timestamp, final Set<String> keys) {
            this.timestamp = timestamp;
            this.keys = keys;
        }

        public long getTimestamp() {
            return timestamp;
        }

        public Set<String> getKeys() {
            return keys;
        }

        public static ListingSnapshot empty() {
            return new ListingSnapshot(0L, Collections.emptySet());
        }
    }

    @Override
    public List<ConfigVerificationResult> verify(final ProcessContext context, final ComponentLog logger, final Map<String, String> attributes) {
        final S3Client client = createClient(context, attributes);

        final List<ConfigVerificationResult> results = new ArrayList<>(super.verify(context, logger, attributes));
        final String bucketName = context.getProperty(BUCKET_WITHOUT_DEFAULT_VALUE).evaluateAttributeExpressions(attributes).getValue();

        if (bucketName == null || bucketName.isBlank()) {
            results.add(new ConfigVerificationResult.Builder()
                .verificationStepName("Perform Listing")
                .outcome(Outcome.FAILED)
                .explanation("Bucket Name must be specified")
                .build());

            return results;
        }

        // Attempt to perform a listing of objects in the S3 bucket
        try {
            final S3BucketLister bucketLister = getS3BucketLister(context, client);
            int totalItems = 0;
            int totalMatchingItems = 0;
            do {
                final List<ObjectVersion> objectVersionList = bucketLister.listVersions();
                final long currentTime = System.currentTimeMillis();
                for (final ObjectVersion objectVersion : objectVersionList) {
                    totalItems++;
                    if (includeObjectInListing(objectVersion, currentTime)) {
                        totalMatchingItems++;
                    }
                }
                bucketLister.setNextMarker();
            } while (bucketLister.isTruncated());

            results.add(new ConfigVerificationResult.Builder()
                .verificationStepName("Perform Listing")
                .outcome(Outcome.SUCCESSFUL)
                .explanation("Successfully listed contents of bucket '" + bucketName + "', finding " + totalItems + " total object(s). "
                        + totalMatchingItems + " objects matched the filter.")
                .build());

            logger.info("Successfully verified configuration");
        } catch (final Exception e) {
            logger.warn("Failed to verify configuration. Could not list contents of bucket '{}'", bucketName, e);

            results.add(new ConfigVerificationResult.Builder()
                .verificationStepName("Perform Listing")
                .outcome(Outcome.FAILED)
                .explanation("Failed to list contents of bucket '" + bucketName + "': " + e.getMessage())
                .build());
        }

        return results;
    }

    /**
     * Return whether to include the entity in the listing, based on the minimum and maximum object age (if configured).
     */
    private boolean includeObjectInListing(final ObjectVersion objectVersion, final long currentTimeMillis) {
        final long lastModifiedTime = objectVersion.lastModified().toEpochMilli();

        return (minObjectAgeMilliseconds == null || currentTimeMillis >= lastModifiedTime + minObjectAgeMilliseconds)
                && (maxObjectAgeMilliseconds == null || currentTimeMillis <= lastModifiedTime + maxObjectAgeMilliseconds);
    }

    private static ObjectVersion s3ObjectToObjectVersion(final S3Object s3Object) {
        return ObjectVersion.builder()
                .eTag(s3Object.eTag())
                .key(s3Object.key())
                .lastModified(s3Object.lastModified())
                .owner(s3Object.owner())
                .size(s3Object.size())
                .storageClass(s3Object.storageClassAsString())
                .isLatest(true)
                .build();
    }

    ListingSnapshot getListingSnapshot() {
        return listing.get();
    }

    ListedEntityTracker<ListableEntityWrapper<ObjectVersion>> getListedEntityTracker() {
        return listedEntityTracker;
    }

    boolean isResetTracking() {
        return resetTracking;
    }
}
