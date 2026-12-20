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

package org.apache.kylin.rest.service;

import static org.apache.kylin.common.constant.Constants.HIDDEN_VALUE;
import static org.apache.kylin.common.constant.Constants.KYLIN_SOURCE_JDBC_DRIVER_KEY;
import static org.apache.kylin.common.constant.Constants.KYLIN_SOURCE_JDBC_PASS_KEY;
import static org.apache.kylin.common.constant.Constants.MAX_FILENAME_LENGTH;
import static org.apache.kylin.metadata.model.MaintainModelType.MANUAL_MAINTAIN;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.FutureTask;

import org.apache.kylin.common.KylinConfig;
import org.apache.kylin.common.exception.KylinException;
import org.apache.kylin.common.msg.Message;
import org.apache.kylin.common.msg.MsgPicker;
import org.apache.kylin.common.persistence.transaction.UnitOfWork;
import org.apache.kylin.common.util.EncryptUtil;
import org.apache.kylin.common.util.JsonUtil;
import org.apache.kylin.common.util.NLocalFileMetadataTestCase;
import org.apache.kylin.common.util.Pair;
import org.apache.kylin.common.util.TimeUtil;
import org.apache.kylin.constants.AclConstants;
import org.apache.kylin.guava30.shaded.common.collect.Lists;
import org.apache.kylin.guava30.shaded.common.collect.Maps;
import org.apache.kylin.guava30.shaded.common.collect.Sets;
import org.apache.kylin.job.common.ShellExecutable;
import org.apache.kylin.job.constant.JobStatusEnum;
import org.apache.kylin.job.execution.DefaultExecutable;
import org.apache.kylin.job.execution.ExecutableManager;
import org.apache.kylin.job.execution.ExecutableState;
import org.apache.kylin.job.execution.JobTypeEnum;
import org.apache.kylin.job.util.JobContextUtil;
import org.apache.kylin.metadata.cube.model.NDataflowManager;
import org.apache.kylin.metadata.cube.optimization.FrequencyMap;
import org.apache.kylin.metadata.model.AutoMergeTimeEnum;
import org.apache.kylin.metadata.model.ISourceAware;
import org.apache.kylin.metadata.model.NDataModelManager;
import org.apache.kylin.metadata.project.NProjectManager;
import org.apache.kylin.metadata.project.ProjectInstance;
import org.apache.kylin.metadata.realization.RealizationStatusEnum;
import org.apache.kylin.metadata.recommendation.candidate.JdbcRawRecStore;
import org.apache.kylin.query.pushdown.PushDownRunnerSparkImpl;
import org.apache.kylin.rest.constant.Constant;
import org.apache.kylin.rest.request.JdbcRequest;
import org.apache.kylin.rest.request.JdbcSourceInfoRequest;
import org.apache.kylin.rest.request.JobNotificationConfigRequest;
import org.apache.kylin.rest.request.MultiPartitionConfigRequest;
import org.apache.kylin.rest.request.OwnerChangeRequest;
import org.apache.kylin.rest.request.ProjectExclusionRequest;
import org.apache.kylin.rest.request.ProjectGeneralInfoRequest;
import org.apache.kylin.rest.request.PushDownConfigRequest;
import org.apache.kylin.rest.request.PushDownProjectConfigRequest;
import org.apache.kylin.rest.request.SegmentConfigRequest;
import org.apache.kylin.rest.request.ShardNumConfigRequest;
import org.apache.kylin.rest.response.ProjectConfigResponse;
import org.apache.kylin.rest.response.StorageVolumeInfoResponse;
import org.apache.kylin.rest.response.UserProjectPermissionResponse;
import org.apache.kylin.rest.security.AclPermissionEnum;
import org.apache.kylin.rest.security.KerberosLoginManager;
import org.apache.kylin.rest.service.task.QueryHistoryMetaUpdateScheduler;
import org.apache.kylin.rest.util.AclEvaluate;
import org.apache.kylin.rest.util.AclUtil;
import org.apache.kylin.streaming.manager.StreamingJobManager;
import org.apache.kylin.streaming.metadata.StreamingJobMeta;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.authentication.TestingAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.multipart.MultipartFile;

import alluxio.shaded.client.org.apache.commons.lang3.StringUtils;
import lombok.val;
import lombok.var;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class ProjectServiceTest extends NLocalFileMetadataTestCase {
    private static final String PROJECT = "default";
    private static final String PROJECT_JDBC = "jdbc";
    private static final String PUSHDOWN_JDBC_PASSWORD = "kylin.query.pushdown.jdbc.password";
    private static final String MODEL_ID = "89af4ee2-2cdb-4b07-b39e-4c29856309aa";

    @InjectMocks
    private final ProjectService projectService = Mockito.spy(ProjectService.class);

    private final ProjectSmartServiceSupporter projectSmartService = null;

    @InjectMocks
    private final ModelService modelService = Mockito.spy(ModelService.class);

    @Mock
    private final AclEvaluate aclEvaluate = Mockito.spy(AclEvaluate.class);

    @Mock
    private final AsyncTaskServiceSupporter asyncTaskService = Mockito.spy(AsyncTaskServiceSupporter.class);

    @Mock
    private final AccessService accessService = Mockito.spy(AccessService.class);

    @Mock
    private final UserService userService = Mockito.spy(UserService.class);

    @Mock
    private final UserAclService userAclService = Mockito.spy(UserAclService.class);

    @Rule
    public ExpectedException thrown = ExpectedException.none();

    private NProjectManager projectManager;

    private JdbcRawRecStore jdbcRawRecStore;

    @Before
    public void setUp() {
        JobContextUtil.cleanUp();
        overwriteSystemProp("HADOOP_USER_NAME", "root");
        overwriteSystemProp("kylin.cube.low-frequency-threshold", "5");
        createTestMetadata();
        SecurityContextHolder.getContext()
                .setAuthentication(new TestingAuthenticationToken("ADMIN", "ADMIN", Constant.ROLE_ADMIN));
        ReflectionTestUtils.setField(aclEvaluate, "aclUtil", Mockito.spy(AclUtil.class));
        ReflectionTestUtils.setField(aclEvaluate, "userAclService", userAclService);
        ReflectionTestUtils.setField(userAclService, "userService", userService);
        ReflectionTestUtils.setField(projectService, "aclEvaluate", aclEvaluate);
        ReflectionTestUtils.setField(projectService, "accessService", accessService);
        ReflectionTestUtils.setField(projectService, "projectModelSupporter", modelService);
        ReflectionTestUtils.setField(projectService, "userService", userService);
        ReflectionTestUtils.setField(projectService, "projectSmartService", projectSmartService);
        ReflectionTestUtils.setField(projectService, "asyncTaskService", asyncTaskService);

        ReflectionTestUtils.setField(modelService, "aclEvaluate", aclEvaluate);
        projectManager = NProjectManager.getInstance(KylinConfig.getInstanceFromEnv());
        try {
            jdbcRawRecStore = new JdbcRawRecStore(getTestConfig());
        } catch (Exception e) {
            log.error("initialize rec store failed.");
        }

        JobContextUtil.getJobInfoDao(getTestConfig());
    }

    @After
    public void tearDown() {
        JobContextUtil.cleanUp();
        cleanupTestMetadata();
    }

    @Test
    public void testCreateProjectSemiMode() {
        ProjectInstance projectInstance = new ProjectInstance();
        KylinConfig.getInstanceFromEnv().setProperty("kylin.metadata.semi-automatic-mode", "true");
        projectInstance.setName("project11");
        UnitOfWork.doInTransactionWithRetry(() -> {
            projectService.createProject(projectInstance.getName(), projectInstance);
            return null;
        }, projectInstance.getName());
        ProjectInstance projectInstance2 = projectManager.getProject("project11");
        Assert.assertNotNull(projectInstance2);
        Assert.assertEquals("true", projectInstance2.getOverrideKylinProps().get("kylin.metadata.semi-automatic-mode"));
        projectManager.dropProject("project11");
    }

    @Test
    public void testCreateProjectManualMaintainPass() {

        ProjectInstance projectInstance = new ProjectInstance();
        projectInstance.setName("project11");
        UnitOfWork.doInTransactionWithRetry(() -> {
            projectService.createProject(projectInstance.getName(), projectInstance);
            return null;
        }, projectInstance.getName());
        ProjectInstance projectInstance2 = projectManager.getProject("project11");
        Assert.assertNotNull(projectInstance2);
        Assert.assertFalse(projectInstance2.isSemiAutoMode());
        Assert.assertEquals(MANUAL_MAINTAIN, projectInstance2.getMaintainModelType());
        projectManager.dropProject("project11");
    }

    @Test
    public void testCreateProjectException() throws Exception {

        ProjectInstance projectInstance = new ProjectInstance();
        projectInstance.setName(PROJECT);
        thrown.expect(KylinException.class);
        thrown.expectMessage("The project name \"default\" already exists. Please rename it.");
        projectService.createProject(projectInstance.getName(), projectInstance);

    }

    @Test
    public void testGetReadableProjectsByName() {
        Mockito.doReturn(true).when(aclEvaluate).hasProjectAdminPermission(Mockito.any(ProjectInstance.class));
        List<ProjectInstance> projectInstances = projectService.getReadableProjects(PROJECT, true);
        Assert.assertTrue(projectInstances.size() == 1 && projectInstances.get(0).getName().equals(PROJECT));

    }

    @Test
    public void testGetReadableProjectsByFuzzyName() {
        Mockito.doReturn(true).when(aclEvaluate).hasProjectAdminPermission(Mockito.any(ProjectInstance.class));
        List<ProjectInstance> projectInstances = projectService.getReadableProjects("TOP", false);
        Assert.assertTrue(projectInstances.size() == 1 && projectInstances.get(0).getName().equals("top_n"));

        projectInstances = projectService.getReadableProjects("not_exist_project", false);
        Assert.assertEquals(0, projectInstances.size());
    }

    @Test
    public void testGetReadableProjects() {
        Mockito.doReturn(true).when(aclEvaluate).hasProjectAdminPermission(Mockito.any(ProjectInstance.class));
        List<ProjectInstance> projectInstances = projectService.getReadableProjects("", false);
        Assert.assertEquals(35, projectInstances.size());
    }

    @Test
    public void testGetAdminProjects() throws Exception {
        Mockito.doReturn(true).when(aclEvaluate).hasProjectAdminPermission(Mockito.any(ProjectInstance.class));
        List<ProjectInstance> projectInstances = projectService.getAdminProjects();
        Assert.assertEquals(35, projectInstances.size());
    }

    @Test
    public void testGetReadableProjectsNoPermission() {
        Mockito.doReturn(false).when(aclEvaluate).hasProjectReadPermission(Mockito.any(ProjectInstance.class));
        List<ProjectInstance> projectInstances = projectService.getReadableProjects();
        Assert.assertEquals(0, projectInstances.size());
    }

    @Test
    public void testGetReadableProjectsHasNoPermissionProject() {
        Mockito.doReturn(true).when(aclEvaluate).hasProjectAdminPermission(Mockito.any(ProjectInstance.class));
        List<ProjectInstance> projectInstances = projectService.getReadableProjects("", false);
        Assert.assertEquals(35, projectInstances.size());

    }

    @Test
    public void testGetProjectsWrapWIthUserPermission() throws Exception {
        Mockito.doReturn(Mockito.mock(UserDetails.class)).when(userService).loadUserByUsername(Mockito.anyString());
        Mockito.doReturn(true).when(userService).isGlobalAdmin(Mockito.any(UserDetails.class));
        List<UserProjectPermissionResponse> projectInstances = projectService
                .getProjectsFilterByExactMatchAndPermissionWrapperUserPermission("default", true,
                        AclPermissionEnum.READ);
        Assert.assertEquals(1, projectInstances.size());
        Assert.assertEquals("ADMINISTRATION", projectInstances.get(0).getPermission());
    }

    @Test
    public void testUpdateThreshold() throws Exception {
        Mockito.doReturn(true).when(aclEvaluate).hasProjectAdminPermission(Mockito.any(ProjectInstance.class));
        projectService.updateQueryAccelerateThresholdConfig(PROJECT, 30, false);
        List<ProjectInstance> projectInstances = projectService.getReadableProjects(PROJECT, false);
        Assert.assertEquals("30",
                projectInstances.get(0).getOverrideKylinProps().get("kylin.favorite.query-accelerate-threshold"));
        Assert.assertEquals("false",
                projectInstances.get(0).getOverrideKylinProps().get("kylin.favorite.query-accelerate-tips-enable"));
    }

    @Test
    public void testGetThreshold() {
        val response = projectService.getQueryAccelerateThresholdConfig(PROJECT);
        Assert.assertEquals(20, response.getThreshold());
        Assert.assertTrue(response.isTipsEnabled());
    }

    @Test
    public void testUpdateStorageQuotaConfig() {
        Assert.assertThrows(
                "No valid storage quota size, Please set an integer greater than or equal to 1TB "
                        + "to 'storage_quota_size', unit byte.",
                KylinException.class, () -> projectService.updateStorageQuotaConfig(PROJECT, 2147483648L));

        projectService.updateStorageQuotaConfig(PROJECT, 1024L * 1024 * 1024 * 1024);
        Assert.assertEquals(1024L * 1024 * 1024 * 1024,
                NProjectManager.getInstance(getTestConfig()).getProject(PROJECT).getConfig().getStorageQuotaSize());

    }

    @Test
    public void testGetStorageVolumeInfoResponse() {
        overwriteSystemProp("kylin.storage.check-quota-enabled", "true");
        getTestConfig().setProperty("kylin.metadata.semi-automatic-mode", "true");
        prepareLayoutHitCount();
        String error = "do not use aclEvalute in getStorageVolumeInfoResponse, because backend thread would invoke this method in (BootstrapCommand.class)";
        Mockito.doThrow(new RuntimeException(error)).when(aclEvaluate).checkProjectReadPermission(Mockito.any());
        Mockito.doThrow(new RuntimeException(error)).when(aclEvaluate).checkProjectOperationPermission(Mockito.any());
        Mockito.doThrow(new RuntimeException(error)).when(aclEvaluate).checkProjectWritePermission(Mockito.any());
        Mockito.doThrow(new RuntimeException(error)).when(aclEvaluate).checkProjectAdminPermission(Mockito.any());
        Mockito.doThrow(new RuntimeException(error)).when(aclEvaluate).checkIsGlobalAdmin();
        StorageVolumeInfoResponse storageVolumeInfoResponse = projectService.getStorageVolumeInfoResponse(PROJECT);

        Assert.assertEquals(10240L * 1024 * 1024 * 1024, storageVolumeInfoResponse.getStorageQuotaSize());
        Assert.assertEquals(261120, storageVolumeInfoResponse.getGarbageStorageSize());
    }

    private void prepareLayoutHitCount() {
        val dataflowManager = NDataflowManager.getInstance(getTestConfig(), PROJECT);

        long currentTime = System.currentTimeMillis();
        long currentDate = TimeUtil.getDayStart(currentTime);
        long dayInMillis = 24 * 60 * 60 * 1000L;

        dataflowManager.updateDataflow(MODEL_ID, copyForWrite -> {
            copyForWrite.setLayoutHitCount(new HashMap<Long, FrequencyMap>() {
                {
                    put(1L, new FrequencyMap(new TreeMap<Long, Integer>() {
                        {
                            put(currentDate - 7 * dayInMillis, 1);
                            put(currentDate - 30 * dayInMillis, 12);
                        }
                    }));
                    put(10001L, new FrequencyMap(new TreeMap<Long, Integer>() {
                        {
                            put(currentDate - 7 * dayInMillis, 1);
                            put(currentDate - 30 * dayInMillis, 2);
                        }
                    }));
                    put(1000001L, new FrequencyMap(new TreeMap<Long, Integer>() {
                        {
                            put(currentDate - 30 * dayInMillis, 10);
                        }
                    }));
                }
            });
        });
    }

    @Test
    public void testGetProjectConfig() {
        val response = projectService.getProjectConfig(PROJECT);
        Assert.assertEquals(20, response.getFavoriteQueryThreshold());
        Assert.assertFalse(response.isAutoMergeEnabled());
        Assert.assertFalse(response.getRetentionRange().isRetentionRangeEnabled());
        Assert.assertFalse(response.isExposeComputedColumn());
        Assert.assertFalse(response.isTableExclusionEnabled());
    }

    @Test
    public void testProjectResponsesRedactJdbcCredentials() throws IOException {
        Map<String, String> originalOverrides = createJdbcCredentialOverrides();
        ProjectInstance storedProject = projectManager.getProject(PROJECT);
        UserDetails user = Mockito.mock(UserDetails.class);
        Mockito.doReturn(user).when(userService).loadUserByUsername(Mockito.anyString());
        Mockito.doReturn(true, false).when(userService).isGlobalAdmin(user);
        Mockito.doReturn(true).when(aclEvaluate).hasProjectReadPermission(Mockito.any(ProjectInstance.class));
        Mockito.doReturn(Pair.newPair(AclConstants.READ, null)).when(accessService).getUserNormalPermission(PROJECT,
                user);

        for (AclPermissionEnum permission : Arrays.asList(AclPermissionEnum.ADMINISTRATION, AclPermissionEnum.READ)) {
            val configResponse = projectService.getProjectConfig(PROJECT);
            val listing = projectService.getProjectsFilterByExactMatchAndPermissionWrapperUserPermission(PROJECT,
                    true, AclPermissionEnum.READ);
            Assert.assertEquals(1, listing.size());
            Assert.assertEquals(permission.name(), listing.get(0).getPermission());
            Assert.assertEquals(HIDDEN_VALUE, configResponse.getJdbcSourcePass());
            for (Object response : Arrays.asList(configResponse, listing.get(0))) {
                val overrides = JsonUtil.valueToTree(response).path("override_kylin_properties");
                Assert.assertEquals(HIDDEN_VALUE, overrides.path(KYLIN_SOURCE_JDBC_PASS_KEY).asText());
                Assert.assertEquals(HIDDEN_VALUE, overrides.path(PUSHDOWN_JDBC_PASSWORD).asText());
                Assert.assertEquals("10", overrides.path("kylin.job.max-concurrent-jobs").asText());
            }
        }
        Assert.assertEquals(originalOverrides, storedProject.getOverrideKylinProps());
        Assert.assertEquals(originalOverrides, projectManager.getProject(PROJECT).getOverrideKylinProps());
    }

    @Test
    public void testUpdateProjectConfigPreservesMaskedJdbcCredentials() {
        Map<String, String> originalOverrides = createJdbcCredentialOverrides();
        Map<String, String> overrides = Maps.newHashMap();
        overrides.put(KYLIN_SOURCE_JDBC_PASS_KEY, HIDDEN_VALUE);
        overrides.put(PUSHDOWN_JDBC_PASSWORD, HIDDEN_VALUE);
        overrides.put("kylin.job.max-concurrent-jobs", "12");

        projectService.updateProjectConfig(PROJECT, overrides);

        Map<String, String> updatedOverrides = projectManager.getProject(PROJECT).getOverrideKylinProps();
        Assert.assertEquals(originalOverrides.get(KYLIN_SOURCE_JDBC_PASS_KEY),
                updatedOverrides.get(KYLIN_SOURCE_JDBC_PASS_KEY));
        Assert.assertEquals(originalOverrides.get(PUSHDOWN_JDBC_PASSWORD), updatedOverrides.get(PUSHDOWN_JDBC_PASSWORD));
        Assert.assertEquals("12", updatedOverrides.get("kylin.job.max-concurrent-jobs"));
    }

    private Map<String, String> createJdbcCredentialOverrides() {
        Map<String, String> overrides = Maps.newLinkedHashMap();
        overrides.put(KYLIN_SOURCE_JDBC_PASS_KEY, "test-source-password");
        overrides.put(PUSHDOWN_JDBC_PASSWORD, "test-pushdown-password");
        overrides.put("kylin.job.max-concurrent-jobs", "10");
        projectService.updateProjectConfig(PROJECT, overrides);
        return Maps.newLinkedHashMap(projectManager.getProject(PROJECT).getOverrideKylinProps());
    }

    @Test
    public void testJobNotificationConfig() {
        val project = PROJECT;
        var response = projectService.getProjectConfig(project);
        val jobNotificationConfigRequest = new JobNotificationConfigRequest();
        jobNotificationConfigRequest.setDataLoadEmptyNotificationEnabled(false);
        jobNotificationConfigRequest.setJobStatesNotification(Lists.newArrayList("finished", "error", "discarded"));
        jobNotificationConfigRequest
                .setJobNotificationEmails(Lists.newArrayList("user1@Kylin.io", "user2@Kylin.io", "user2@Kylin.io"));
        projectService.updateJobNotificationConfig(project, jobNotificationConfigRequest);
        response = projectService.getProjectConfig(project);
        Assert.assertEquals(2, response.getJobNotificationEmails().size());
        Assert.assertEquals(3, response.getJobStatesNotification().size());
        Assert.assertFalse(response.isDataLoadEmptyNotificationEnabled());

        val jobNotificationConfigRequest2 = new JobNotificationConfigRequest();
        jobNotificationConfigRequest2.setJobStatesNotification(Lists.newArrayList("discarded"));
        jobNotificationConfigRequest2.setJobErrorNotificationEnabled(true);
        jobNotificationConfigRequest2.setJobNotificationEmails(Lists.newArrayList("user2@kyligence.io"));
        projectService.updateJobNotificationConfig(project, jobNotificationConfigRequest2);
        response = projectService.getProjectConfig(project);
        Assert.assertEquals(1, response.getJobStatesNotification().size());
        Assert.assertEquals("discarded", response.getJobStatesNotification().get(0));

        jobNotificationConfigRequest
                .setJobNotificationEmails(Lists.newArrayList("@Kylin.io", "user2@.io", "user2@Kylin.io"));
        thrown.expect(KylinException.class);
        projectService.updateJobNotificationConfig(project, jobNotificationConfigRequest);
        thrown = ExpectedException.none();
    }

    @Test
    public void testUpdateSegmentConfigWhenError() {
        val project = PROJECT;

        val segmentConfigRequest = new SegmentConfigRequest();
        segmentConfigRequest.setAutoMergeEnabled(false);
        segmentConfigRequest.setAutoMergeTimeRanges(Collections.singletonList(AutoMergeTimeEnum.DAY));

        segmentConfigRequest.getRetentionRange().setRetentionRangeType(null);
        try {
            projectService.updateSegmentConfig(project, segmentConfigRequest);
            Assert.fail();
        } catch (Exception e) {
            Assert.assertTrue(e instanceof KylinException);
            Assert.assertTrue(e.getMessage().contains(
                    "No valid value for 'retention_range_type', Please set {'DAY', 'MONTH', 'YEAR'} to specify the period of retention."));
        }
        segmentConfigRequest.getVolatileRange().setVolatileRangeNumber(-1);
        try {
            projectService.updateSegmentConfig(project, segmentConfigRequest);
            Assert.fail();
        } catch (Exception e) {
            Assert.assertTrue(e instanceof KylinException);
            Assert.assertTrue(e.getMessage()
                    .contains("No valid value. Please set an integer 'x' to "
                            + "'volatile_range_number'. The 'Auto-Merge' will not merge latest 'x' "
                            + "period(day/week/month/etc..) segments."));
        }
        segmentConfigRequest.getVolatileRange().setVolatileRangeNumber(1);
        segmentConfigRequest.getRetentionRange().setRetentionRangeNumber(-1);
        try {
            projectService.updateSegmentConfig(project, segmentConfigRequest);
            Assert.fail();
        } catch (Exception e) {
            Assert.assertTrue(e instanceof KylinException);
            Assert.assertTrue(e.getMessage().contains("No valid value for 'retention_range_number'."
                    + " Please set an integer 'x' to specify the retention threshold. The system will "
                    + "only retain the segments in the retention threshold (x years before the last data time). "));
        }
        segmentConfigRequest.getRetentionRange().setRetentionRangeNumber(1);
        segmentConfigRequest.setAutoMergeTimeRanges(new ArrayList<>());
        try {
            projectService.updateSegmentConfig(project, segmentConfigRequest);
            Assert.fail();
        } catch (Exception e) {
            Assert.assertTrue(e instanceof KylinException);
            Assert.assertTrue(e.getMessage().contains("No valid value for 'auto_merge_time_ranges'. Please set "
                    + "{'DAY', 'WEEK', 'MONTH', 'QUARTER', 'YEAR'} to specify the period of auto-merge. "));
        }
    }

    @Test
    public void testUpdateProjectConfig() throws IOException {
        val project = PROJECT;

        val description = "test description";
        val request = new ProjectGeneralInfoRequest();
        request.setDescription(description);
        projectService.updateProjectGeneralInfo(project, request);
        var response = projectService.getProjectConfig(project);
        Assert.assertEquals(description, response.getDescription());

        request.setIsSemiAutoMode(true);
        projectService.updateProjectGeneralInfo(project, request);
        response = projectService.getProjectConfig(project);
        Assert.assertTrue(response.isSemiAutomaticMode());

        Assert.assertNull(response.getDefaultDatabase());
        projectService.updateDefaultDatabase(project, "EDW");
        Assert.assertEquals("EDW", projectService.getProjectConfig(project).getDefaultDatabase());

        val segmentConfigRequest = new SegmentConfigRequest();
        segmentConfigRequest.setAutoMergeEnabled(false);
        segmentConfigRequest.setAutoMergeTimeRanges(Collections.singletonList(AutoMergeTimeEnum.DAY));
        segmentConfigRequest.setAutoSegmentBuildEnabled(true);
        projectService.updateSegmentConfig(project, segmentConfigRequest);
        response = projectService.getProjectConfig(project);
        Assert.assertFalse(response.isAutoMergeEnabled());
        Assert.assertTrue(response.isAutoSegmentBuildEnabled());

        val pushDownConfigRequest = new PushDownConfigRequest();
        pushDownConfigRequest.setPushDownEnabled(false);
        projectService.updatePushDownConfig(project, pushDownConfigRequest);
        response = projectService.getProjectConfig(project);
        Assert.assertFalse(response.isPushDownEnabled());

        getTestConfig().setProperty("kylin.query.pushdown.runner-class-name",
                "org.apache.kylin.smart.query.mockup.MockupPushDownRunner");
        pushDownConfigRequest.setPushDownEnabled(true);
        projectService.updatePushDownConfig(project, pushDownConfigRequest);
        response = projectService.getProjectConfig(project);
        Assert.assertTrue(response.isPushDownEnabled());

        // this config should not expose to end users.
        val shardNumConfigRequest = new ShardNumConfigRequest();
        Map<String, String> map = new HashMap<>();
        map.put("DEFAULT.TEST_KYLIN_FACT.LSTG_FORMAT_NAME", "100");
        map.put("DEFAULT.TEST_KYLIN_FACT.SELLER_ID", "50");
        shardNumConfigRequest.setColToNum(map);
        projectService.updateShardNumConfig(project, shardNumConfigRequest);
        val pi = NProjectManager.getInstance(getTestConfig()).getProject(project);
        Assert.assertEquals(
                JsonUtil.readValueAsMap(pi.getConfig().getExtendedOverrides().get("kylin.engine.shard-num-json")), map);

        getTestConfig().setProperty("kylin.query.pushdown.runner-class-name", "");
        pushDownConfigRequest.setPushDownEnabled(true);
        projectService.updatePushDownConfig(project, pushDownConfigRequest);
        val projectConfig = projectManager.getProject(project).getConfig();
        Assert.assertTrue(projectConfig.isPushDownEnabled());
        Assert.assertEquals(PushDownRunnerSparkImpl.class.getName(), projectConfig.getPushDownRunnerClassName());

        val pushDownProjectConfigRequest = new PushDownProjectConfigRequest();
        getTestConfig().setProperty("kylin.query.pushdown.runner-class-name", "");
        getTestConfig().setProperty("kylin.query.pushdown.converter-class-name", "");
        pushDownProjectConfigRequest.setRunnerClassName("org.apache.kylin.query.pushdown.PushDownRunnerSparkImpl");
        pushDownProjectConfigRequest.setConverterClassNames("org.apache.kylin.query.util.PowerBIConverter");
        projectService.updatePushDownProjectConfig(project, pushDownProjectConfigRequest);
        String[] converterClassNames = new String[] { "org.apache.kylin.query.util.PowerBIConverter" };
        // response
        response = projectService.getProjectConfig(project);
        Assert.assertEquals("org.apache.kylin.query.pushdown.PushDownRunnerSparkImpl", response.getRunnerClassName());
        Assert.assertEquals(String.join(",", converterClassNames), response.getConverterClassNames());
        // project config
        val projectConfig2 = projectManager.getProject(project).getConfig();
        Assert.assertEquals("org.apache.kylin.query.pushdown.PushDownRunnerSparkImpl",
                projectConfig2.getPushDownRunnerClassName());
        Assert.assertArrayEquals(converterClassNames, projectConfig2.getPushDownConverterClassNames());
        Assert.assertThrows(KylinException.class, () -> projectService.updateDefaultDatabase(project, "not_exits"));
    }

    @Test
    public void testUpdateProjectConfigAllowsOnlyKafkaTuning() {
        String offsets = "kylin.streaming.kafka-conf.startingOffsets";
        String rate = "kylin.streaming.kafka-conf.maxOffsetsPerTrigger";
        String client = "kylin.streaming.kafka-conf.kafka.client.id";
        Map<String, String> overrides = Maps.newHashMap();
        overrides.put(offsets, "earliest");
        overrides.put(rate, "200");
        overrides.put(" " + client + " ", "project-client");

        Assert.assertThrows(KylinException.class, () -> projectService.updateProjectConfig(PROJECT, overrides));
        Map<String, String> saved = projectManager.getProject(PROJECT).getOverrideKylinProps();
        Assert.assertFalse(saved.containsKey(client));
        Assert.assertFalse(saved.containsKey(rate));

        ProjectInstance newProject = new ProjectInstance();
        newProject.setOverrideKylinProps(KylinConfig.trimKVFromMap(overrides));
        Assert.assertThrows(KylinException.class, () -> projectService.createProject("kafka_tuning", newProject));
        Assert.assertNull(projectManager.getProject("kafka_tuning"));

        overrides.remove(" " + client + " ");
        projectService.updateProjectConfig(PROJECT, overrides);
        saved = projectManager.getProject(PROJECT).getOverrideKylinProps();
        Assert.assertEquals("earliest", saved.get(offsets));
        Assert.assertEquals("200", saved.get(rate));
    }

    @Test
    public void testUpdateProjectConfigAcceptsSafePushdownJdbcConfig() {
        Map<String, String> overrides = Maps.newHashMap();
        overrides.put("kylin.query.pushdown.runner-class-name",
                "org.apache.kylin.query.pushdown.PushDownRunnerJdbcImpl");
        overrides.put("kylin.query.pushdown.jdbc.driver", "org.h2.Driver");
        overrides.put("kylin.query.pushdown.jdbc.url", "jdbc:h2:mem:pushdown;MODE=MYSQL");

        projectService.updateProjectConfig(PROJECT, overrides);

        Map<String, String> projectOverrides = projectManager.getProject(PROJECT).getOverrideKylinProps();
        Assert.assertEquals("org.apache.kylin.query.pushdown.PushDownRunnerJdbcImpl",
                projectOverrides.get("kylin.query.pushdown.runner-class-name"));
        Assert.assertEquals("org.h2.Driver", projectOverrides.get("kylin.query.pushdown.jdbc.driver"));
        Assert.assertEquals("jdbc:h2:mem:pushdown;MODE=MYSQL", projectOverrides.get("kylin.query.pushdown.jdbc.url"));
    }

    @Test
    public void testUpdateProjectConfigRejectsUnsafePushdownJdbcUrl() {
        Map<String, String> overrides = Maps.newHashMap();
        overrides.put("kylin.query.pushdown.runner-class-name",
                "org.apache.kylin.query.pushdown.PushDownRunnerJdbcImpl");
        overrides.put("kylin.query.pushdown.jdbc.driver", "org.h2.Driver");
        overrides.put(" kylin.query.pushdown.jdbc.url ",
                "jdbc:h2:mem:pushdown;INIT=RUNSCRIPT FROM 'http://127.0.0.1/init.sql'");

        Assert.assertThrows(KylinException.class, () -> projectService.updateProjectConfig(PROJECT, overrides));
        Assert.assertNull(
                projectManager.getProject(PROJECT).getOverrideKylinProps().get("kylin.query.pushdown.jdbc.url"));
    }

    @Test
    public void testPushdownJdbcValidationFollowsSourceWhiteListSwitch() {
        Map<String, String> overrides = Maps.newHashMap();
        overrides.put("kylin.query.pushdown.jdbc.driver", "org.apache.hive.jdbc.HiveDriver");
        overrides.put("kylin.query.pushdown.jdbc.url", "jdbc:hive2://localhost:10000/default");

        // the white list is on by default and hive2 is not one of its default schemes
        Assert.assertThrows(KylinException.class, () -> projectService.updateProjectConfig(PROJECT, overrides));
        Assert.assertNull(
                projectManager.getProject(PROJECT).getOverrideKylinProps().get("kylin.query.pushdown.jdbc.url"));

        overwriteSystemProp("kylin.source.jdbc.white-list.enabled", "false");
        projectService.updateProjectConfig(PROJECT, overrides);
        Assert.assertEquals("jdbc:hive2://localhost:10000/default",
                projectManager.getProject(PROJECT).getOverrideKylinProps().get("kylin.query.pushdown.jdbc.url"));
    }

    @Test
    public void testUpdateProjectConfigAcceptsValidPushdownClasses() {
        String runnerKey = "kylin.query.pushdown.runner-class-name";
        String partitionRunnerKey = "kylin.query.pushdown.partition-check.runner-class-name";
        String converterKey = "kylin.query.pushdown.converter-class-names";
        Map<String, String> overrides = Maps.newHashMap();
        overrides.put(runnerKey, " org.apache.kylin.query.pushdown.PushDownRunnerSparkImpl ");
        overrides.put(partitionRunnerKey, "org.apache.kylin.query.pushdown.PushDownRunnerJdbcImpl");
        overrides.put(converterKey,
                "org.apache.kylin.query.security.RowFilter , org.apache.kylin.query.util.DialectConverter");
        projectService.updateProjectConfig(PROJECT, overrides);

        val projectConfig = projectManager.getProject(PROJECT).getConfig();
        Assert.assertEquals("org.apache.kylin.query.pushdown.PushDownRunnerSparkImpl",
                projectConfig.getPushDownRunnerClassName());
        Assert.assertEquals("org.apache.kylin.query.pushdown.PushDownRunnerJdbcImpl",
                projectConfig.getPartitionCheckRunnerClassName());
        Assert.assertArrayEquals(
                new String[] { "org.apache.kylin.query.security.RowFilter",
                        "org.apache.kylin.query.util.DialectConverter" },
                projectConfig.getPushDownConverterClassNames());

        // blank values name no class, so there is nothing to validate
        Map<String, String> blanks = Maps.newHashMap();
        blanks.put(runnerKey, "");
        blanks.put(partitionRunnerKey, " ");
        blanks.put(converterKey, "");
        projectService.updateProjectConfig(PROJECT, blanks);
        Map<String, String> projectOverrides = projectManager.getProject(PROJECT).getOverrideKylinProps();
        Assert.assertEquals("", projectOverrides.get(runnerKey));
        Assert.assertEquals("", projectOverrides.get(partitionRunnerKey));
        Assert.assertEquals("", projectOverrides.get(converterKey));
    }

    @Test
    public void testUpdateProjectConfigRejectsInvalidPushdownClasses() {
        String runnerKey = "kylin.query.pushdown.runner-class-name";
        String partitionRunnerKey = "kylin.query.pushdown.partition-check.runner-class-name";
        String converterKey = "kylin.query.pushdown.converter-class-names";
        String sparkRunner = "org.apache.kylin.query.pushdown.PushDownRunnerSparkImpl";
        String powerBIConverter = "org.apache.kylin.query.util.PowerBIConverter";
        String[][] invalidConfigs = {
                // the class does not exist
                { runnerKey, "org.apache.kylin.query.pushdown.NotExistRunner" },
                { partitionRunnerKey, "org.apache.kylin.query.pushdown.NotExistRunner" },
                { converterKey, "org.apache.kylin.query.util.NotExistConverter" },
                // the interface itself is not an implementation
                { runnerKey, "org.apache.kylin.source.adhocquery.IPushDownRunner" },
                { converterKey, "org.apache.kylin.source.adhocquery.IPushDownConverter" },
                // a converter is not a runner, and a runner is not a converter
                { runnerKey, powerBIConverter }, { partitionRunnerKey, powerBIConverter },
                { converterKey, sparkRunner },
                // one invalid entry fails the whole converter list
                { converterKey, powerBIConverter + ",java.util.ArrayList" },
                // a runner key names a single class, not a list
                { runnerKey, sparkRunner + "," + sparkRunner } };

        for (String[] invalidConfig : invalidConfigs) {
            Map<String, String> overrides = Maps.newHashMap();
            overrides.put(invalidConfig[0], invalidConfig[1]);
            KylinException e = Assert.assertThrows(invalidConfig[1], KylinException.class,
                    () -> projectService.updateProjectConfig(PROJECT, overrides));
            Assert.assertEquals("Unsupported query pushdown class for '" + invalidConfig[0] + "'", e.getMessage());
            Assert.assertNull(projectManager.getProject(PROJECT).getOverrideKylinProps().get(invalidConfig[0]));
        }
    }

    @Test
    public void testUpdatePushdownProjectConfigValidatesClasses() {
        String dialectConverter = "org.apache.kylin.query.util.DialectConverter";
        PushDownProjectConfigRequest request = new PushDownProjectConfigRequest();
        request.setRunnerClassName("org.apache.kylin.sdk.datasource.PushDownRunnerSDKImpl");
        // a real converter that the system-level converter list does not contain
        Assert.assertFalse(Arrays.asList(getTestConfig().getPushDownConverterClassNames()).contains(dialectConverter));
        request.setConverterClassNames(dialectConverter);
        projectService.updatePushDownProjectConfig(PROJECT, request);
        Assert.assertEquals("org.apache.kylin.sdk.datasource.PushDownRunnerSDKImpl",
                projectManager.getProject(PROJECT).getConfig().getPushDownRunnerClassName());
        Assert.assertArrayEquals(new String[] { dialectConverter },
                projectManager.getProject(PROJECT).getConfig().getPushDownConverterClassNames());

        // a rejected update keeps the previous project setting
        request.setConverterClassNames("java.util.ArrayList");
        Assert.assertThrows(KylinException.class, () -> projectService.updatePushDownProjectConfig(PROJECT, request));
        Assert.assertArrayEquals(new String[] { dialectConverter },
                projectManager.getProject(PROJECT).getConfig().getPushDownConverterClassNames());
    }

    @Test
    public void testPushdownClassValidationIndependentOfSystemConfig() {
        // neither class is listed in the system-level pushdown config
        overwriteSystemProp("kylin.query.pushdown.runner-class-name", "");
        overwriteSystemProp("kylin.query.pushdown.converter-class-names",
                "org.apache.kylin.query.util.PowerBIConverter");
        Map<String, String> overrides = Maps.newHashMap();
        overrides.put("kylin.query.pushdown.runner-class-name",
                "org.apache.kylin.sdk.datasource.PushDownRunnerSDKImpl");
        overrides.put("kylin.query.pushdown.converter-class-names",
                "org.apache.kylin.query.util.PowerBIConverter, org.apache.kylin.query.util.DialectConverter");
        projectService.updateProjectConfig(PROJECT, overrides);
        Assert.assertEquals("org.apache.kylin.sdk.datasource.PushDownRunnerSDKImpl", projectManager.getProject(PROJECT)
                .getOverrideKylinProps().get("kylin.query.pushdown.runner-class-name"));

        // a real class that is not a converter / runner, even if the system-level config names it
        overwriteSystemProp("kylin.query.pushdown.converter-class-names", "java.util.ArrayList");
        overwriteSystemProp("kylin.query.pushdown.runner-class-name", "java.util.ArrayList");
        for (String key : new String[] { "kylin.query.pushdown.converter-class-names",
                "kylin.query.pushdown.runner-class-name", "kylin.query.pushdown.partition-check.runner-class-name" }) {
            Map<String, String> invalid = Maps.newHashMap();
            invalid.put(key, "java.util.ArrayList");
            Assert.assertThrows(KylinException.class, () -> projectService.updateProjectConfig(PROJECT, invalid));
        }
    }

    @Test
    public void testUpdateProjectConfigRejectsMismatchedPushdownDriver() {
        Map<String, String> overrides = Maps.newHashMap();
        overrides.put("kylin.query.pushdown.jdbc.driver", "com.mysql.cj.jdbc.Driver");
        overrides.put("kylin.query.pushdown.jdbc.url", "jdbc:h2:mem:pushdown");

        Assert.assertThrows(KylinException.class, () -> projectService.updateProjectConfig(PROJECT, overrides));
        Assert.assertNull(
                projectManager.getProject(PROJECT).getOverrideKylinProps().get("kylin.query.pushdown.jdbc.driver"));
    }

    @Test
    public void testUpdateProjectConfigRejectsUnknownPushdownRunnerClass() {
        Map<String, String> overrides = Maps.newHashMap();
        overrides.put("kylin.query.pushdown.runner-class-name", "java.lang.Runtime");

        Assert.assertThrows(KylinException.class, () -> projectService.updateProjectConfig(PROJECT, overrides));
        Assert.assertNull(projectManager.getProject(PROJECT).getOverrideKylinProps()
                .get("kylin.query.pushdown.runner-class-name"));
    }

    @Test
    public void testUpdatePushdownProjectConfigRejectsUnknownRunnerClass() {
        PushDownProjectConfigRequest request = new PushDownProjectConfigRequest();
        request.setRunnerClassName("java.lang.Runtime");

        Assert.assertThrows(KylinException.class, () -> projectService.updatePushDownProjectConfig(PROJECT, request));
    }

    @Test
    public void testUpdateProjectConfigTrim() {

        Map<String, String> testOverrideP = Maps.newLinkedHashMap();
        testOverrideP.put(" testk1 ", " testv1 ");
        testOverrideP.put("tes   tk2", "test    v2");
        testOverrideP.put("      tes    tk3 ", "    t     estv3    ");
        testOverrideP.put("kylin.job.max-concurrent-jobs", "10");

        projectService.updateProjectConfig(PROJECT, testOverrideP);

        val kylinConfigExt = projectManager.getProject(PROJECT).getConfig().getExtendedOverrides();

        Assert.assertEquals("testv1", kylinConfigExt.get("testk1"));
        Assert.assertEquals("test    v2", kylinConfigExt.get("tes   tk2"));
        Assert.assertEquals("t     estv3", kylinConfigExt.get("tes    tk3"));
        Assert.assertEquals("10", kylinConfigExt.get("kylin.job.max-concurrent-jobs"));

        try {
            Map<String, String> testOverrideWithIllegalValue = Maps.newLinkedHashMap();
            testOverrideWithIllegalValue.put("kylin.query.convert-sum-expression-enabled", "true");
            testOverrideWithIllegalValue.put("kylin.job.max-concurrent-jobs", "test");
            projectService.updateProjectConfig(PROJECT, testOverrideWithIllegalValue);
            Assert.fail();
        } catch (Exception e) {
            Assert.assertTrue(e instanceof KylinException);
            Assert.assertTrue(e.getMessage().contains("must be a positive number"));
        }

        try {
            Map<String, String> testOverrideWithOutofRangeValue = Maps.newLinkedHashMap();
            testOverrideWithOutofRangeValue.put("kylin.query.convert-sum-expression-enabled", "true");
            testOverrideWithOutofRangeValue.put("kylin.job.max-concurrent-jobs", "-1");
            projectService.updateProjectConfig(PROJECT, testOverrideWithOutofRangeValue);
            Assert.fail();
        } catch (Exception e) {
            Assert.assertTrue(e instanceof KylinException);
            Assert.assertTrue(e.getMessage().contains("must be a positive number"));
        }

    }

    @Test
    public void testDeleteProjectConfig() {
        Map<String, String> testOverrideP = Maps.newLinkedHashMap();
        testOverrideP.put("testk1", "testv1");

        projectService.updateProjectConfig(PROJECT, testOverrideP);

        var kylinConfigExt = projectManager.getProject(PROJECT).getConfig().getExtendedOverrides();
        Assert.assertEquals("testv1", kylinConfigExt.get("testk1"));

        projectService.deleteProjectConfig(PROJECT, "testk1");

        kylinConfigExt = projectManager.getProject(PROJECT).getConfig().getExtendedOverrides();
        Assert.assertNull(kylinConfigExt.get("testk1"));
    }

    @Test
    public void testMultiPartitionConfig() {
        val project = PROJECT;
        val modelId = "b780e4e4-69af-449e-b09f-05c90dfa04b6";
        NDataflowManager dfm = NDataflowManager.getInstance(getTestConfig(), project);

        MultiPartitionConfigRequest request1 = new MultiPartitionConfigRequest(true);
        projectService.updateMultiPartitionConfig(project, request1, modelService);
        Assert.assertEquals(RealizationStatusEnum.ONLINE, dfm.getDataflow(modelId).getStatus());

        MultiPartitionConfigRequest request2 = new MultiPartitionConfigRequest(false);
        projectService.updateMultiPartitionConfig(project, request2, modelService);
        Assert.assertEquals(RealizationStatusEnum.OFFLINE, dfm.getDataflow(modelId).getStatus());
    }

    @Test
    public void testDropProject() {
        KylinConfig.getInstanceFromEnv().setMetadataUrl(
                "test@jdbc,driverClassName=org.h2.Driver,url=jdbc:h2:mem:db_default;DB_CLOSE_DELAY=-1;MODE=MYSQL,DATABASE_TO_UPPER=FALSE,username=sa,password=");
        val project = "project12";
        ProjectInstance projectInstance = new ProjectInstance();
        projectInstance.setName(project);
        UnitOfWork.doInTransactionWithRetry(() -> {
            projectService.createProject(project, projectInstance);
            return null;
        }, project);
        UnitOfWork.doInTransactionWithRetry(() -> {
            projectService.dropProject(project);
            return null;
        }, project);
        val prjManager = NProjectManager.getInstance(getTestConfig());
        Assert.assertNull(prjManager.getProject(project));
    }

    @Test
    public void testDropStreamingProject() {
        KylinConfig.getInstanceFromEnv().setMetadataUrl(
                "test@jdbc,driverClassName=org.h2.Driver,url=jdbc:h2:mem:db_default;DB_CLOSE_DELAY=-1;MODE=MYSQL,DATABASE_TO_UPPER=FALSE,username=sa,password=");
        val project = "project13";
        ProjectInstance projectInstance = new ProjectInstance();
        projectInstance.setName(project);
        UnitOfWork.doInTransactionWithRetry(() -> {
            projectService.createProject(project, projectInstance);
            return null;
        }, project);
        UnitOfWork.doInTransactionWithRetry(() -> {
            try {
                val mgr = Mockito.spy(StreamingJobManager.getInstance(getTestConfig(), PROJECT));
                val meta1 = new StreamingJobMeta();
                meta1.setCurrentStatus(JobStatusEnum.RUNNING);
                Mockito.when(projectService.getManager(StreamingJobManager.class, project)).thenReturn(mgr);
                Mockito.when(mgr.listAllStreamingJobMeta()).thenReturn(Collections.singletonList(meta1));
                projectService.dropProject(project);
            } catch (Exception e) {
                Assert.assertTrue(e instanceof KylinException);
                Assert.assertEquals("KE-010001008", ((KylinException) e).getErrorCode().getCodeString());
            }
            return null;
        }, project);
        UnitOfWork.doInTransactionWithRetry(() -> {
            try {
                val mgr = Mockito.spy(StreamingJobManager.getInstance(getTestConfig(), PROJECT));
                val meta1 = new StreamingJobMeta();
                meta1.setCurrentStatus(JobStatusEnum.STARTING);
                Mockito.when(projectService.getManager(StreamingJobManager.class, project)).thenReturn(mgr);
                Mockito.when(mgr.listAllStreamingJobMeta()).thenReturn(Collections.singletonList(meta1));
                projectService.dropProject(project);
            } catch (Exception e) {
                Assert.assertTrue(e instanceof KylinException);
                Assert.assertEquals("KE-010001008", ((KylinException) e).getErrorCode().getCodeString());
            }
            return null;
        }, project);
        UnitOfWork.doInTransactionWithRetry(() -> {
            try {
                val mgr = Mockito.spy(StreamingJobManager.getInstance(getTestConfig(), PROJECT));
                val meta1 = new StreamingJobMeta();
                meta1.setCurrentStatus(JobStatusEnum.STARTING);
                Mockito.when(projectService.getManager(StreamingJobManager.class, project)).thenReturn(mgr);
                Mockito.when(mgr.listAllStreamingJobMeta()).thenReturn(Collections.singletonList(meta1));
                projectService.dropProject(project);
            } catch (Exception e) {
                Assert.assertTrue(e instanceof KylinException);
                Assert.assertEquals("KE-010001008", ((KylinException) e).getErrorCode().getCodeString());
            }
            return null;
        }, project);
        UnitOfWork.doInTransactionWithRetry(() -> {
            val mgr = Mockito.spy(StreamingJobManager.getInstance(getTestConfig(), PROJECT));
            val meta1 = new StreamingJobMeta();
            meta1.setCurrentStatus(JobStatusEnum.STOPPED);
            Mockito.when(projectService.getManager(StreamingJobManager.class, project)).thenReturn(mgr);
            Mockito.when(mgr.listAllStreamingJobMeta()).thenReturn(Collections.singletonList(meta1));
            projectService.dropProject(project);
            return null;
        }, project);
    }

    @Test
    public void testDropProjectWithAllJobsBeenKilled() {
        KylinConfig.getInstanceFromEnv().setMetadataUrl(
                "test@jdbc,driverClassName=org.h2.Driver,url=jdbc:h2:mem:db_default;DB_CLOSE_DELAY=-1;MODE=MYSQL,DATABASE_TO_UPPER=FALSE,username=sa,password=");
        val project = "project13";
        ProjectInstance projectInstance = new ProjectInstance();
        projectInstance.setName(project);
        UnitOfWork.doInTransactionWithRetry(() -> {
            projectService.createProject(project, projectInstance);
            return null;
        }, project);

        // init job schedule
        JobContextUtil.getJobContext(getTestConfig());

        ExecutableManager jobMgr = ExecutableManager.getInstance(getTestConfig(), project);

        val job1 = new DefaultExecutable();
        job1.setProject(project);
        job1.setJobType(JobTypeEnum.INDEX_BUILD);
        val task1 = new ShellExecutable();
        job1.addTask(task1);
        jobMgr.addJob(job1);

        jobMgr.updateJobOutput(job1.getId(), ExecutableState.DISCARDED, null, null, null);

        UnitOfWork.doInTransactionWithRetry(() -> {
            projectService.dropProject(project);
            return null;
        }, project);
        val prjManager = NProjectManager.getInstance(getTestConfig());
        Assert.assertNull(prjManager.getProject(project));

        JobContextUtil.cleanUp();
    }

    @Test
    public void testDropProjectWithoutAllJobsBeenKilled() {
        KylinConfig.getInstanceFromEnv().setMetadataUrl(
                "test@jdbc,driverClassName=org.h2.Driver,url=jdbc:h2:mem:db_default;DB_CLOSE_DELAY=-1;MODE=MYSQL,DATABASE_TO_UPPER=FALSE,username=sa,password=");
        val project = "project13";
        ProjectInstance projectInstance = new ProjectInstance();
        projectInstance.setName(project);
        UnitOfWork.doInTransactionWithRetry(() -> {
            projectService.createProject(project, projectInstance);
            return null;
        }, project);

        // init job schedule
        JobContextUtil.getJobContext(getTestConfig());

        ExecutableManager jobMgr = ExecutableManager.getInstance(getTestConfig(), project);

        val job1 = new DefaultExecutable();
        job1.setProject(project);
        job1.setJobType(JobTypeEnum.INDEX_BUILD);
        val task1 = new ShellExecutable();
        job1.addTask(task1);
        jobMgr.addJob(job1);

        val job2 = new DefaultExecutable();
        job2.setProject(project);
        job2.setJobType(JobTypeEnum.INDEX_BUILD);
        val task2 = new ShellExecutable();
        job2.addTask(task2);
        jobMgr.addJob(job2);

        val job3 = new DefaultExecutable();
        job3.setProject(project);
        job3.setJobType(JobTypeEnum.INDEX_BUILD);
        val task3 = new ShellExecutable();
        job3.addTask(task3);
        jobMgr.addJob(job3);

        jobMgr.updateJobOutput(job2.getId(), ExecutableState.PENDING, null, null, null);
        jobMgr.updateJobOutput(job2.getId(), ExecutableState.RUNNING, null, null, null);
        jobMgr.updateJobOutput(job3.getId(), ExecutableState.PAUSED, null, null, null);

        Assert.assertThrows(KylinException.class, () -> projectService.dropProject(project));
        val prjManager = NProjectManager.getInstance(getTestConfig());
        Assert.assertNotNull(prjManager.getProject(project));

        JobContextUtil.cleanUp();
    }

    @Test
    public void testClearManagerCache() throws Exception {
        // this invoke is used for add project manager cache
        NDataModelManager.getInstance(getTestConfig(), "default");

        ConcurrentHashMap<Class, Object> managersCache = getInstances();
        ConcurrentHashMap<Class, ConcurrentHashMap<String, Object>> managersByPrjCache = getInstanceByProject();

        Assert.assertTrue(managersByPrjCache.containsKey(NDataModelManager.class));
        Assert.assertTrue(managersByPrjCache.get(NDataModelManager.class).containsKey("default"));

        Assert.assertTrue(managersCache.containsKey(NProjectManager.class));
        projectService.clearManagerCache("default");

        managersCache = getInstances();
        managersByPrjCache = getInstanceByProject();
        //cleared
        Assert.assertFalse(managersCache.containsKey(NProjectManager.class));
        Assert.assertFalse(managersByPrjCache.get(NDataModelManager.class).containsKey("default"));
    }

    @Test
    public void testSetDataSourceType() {
        projectService.setDataSourceType("default", "11");
        val prjMgr = NProjectManager.getInstance(getTestConfig());
        val prj = prjMgr.getProject("default");
        Assert.assertEquals(11, prj.getSourceType());
    }

    @Ignore("TODO")
    @Test
    public void testUpdateGarbageCleanupConfig() {
        // TODO GarbageCleanupConfig has been moved to FavoriteRules, rewrite this
    }

    private void updateProject() {
        val segmentConfigRequest = new SegmentConfigRequest();
        segmentConfigRequest.setAutoMergeEnabled(false);
        segmentConfigRequest.setAutoMergeTimeRanges(Collections.singletonList(AutoMergeTimeEnum.YEAR));
        projectService.updateSegmentConfig(PROJECT, segmentConfigRequest);

        val jobNotificationConfigRequest = new JobNotificationConfigRequest();
        jobNotificationConfigRequest.setDataLoadEmptyNotificationEnabled(true);
        jobNotificationConfigRequest.setJobStatesNotification(Lists.newArrayList("finished", "error", "discarded"));
        jobNotificationConfigRequest
                .setJobNotificationEmails(Lists.newArrayList("user1@Kylin.io", "user2@Kylin.io", "user2@Kylin.io"));
        projectService.updateJobNotificationConfig(PROJECT, jobNotificationConfigRequest);

        projectService.updateQueryAccelerateThresholdConfig(PROJECT, 30, false);
    }

    @Test
    public void testResetProjectConfig() {
        updateProject();
        var response = projectService.getProjectConfig(PROJECT);
        Assert.assertEquals(2, response.getJobNotificationEmails().size());
        Assert.assertEquals(3, response.getJobStatesNotification().size());
        Assert.assertTrue(response.isDataLoadEmptyNotificationEnabled());

        response = projectService.resetProjectConfig(PROJECT, "job_notification_config");
        Assert.assertEquals(0, response.getJobNotificationEmails().size());
        Assert.assertEquals(0, response.getJobStatesNotification().size());
        Assert.assertFalse(response.isDataLoadEmptyNotificationEnabled());

        response = projectService.resetProjectConfig(PROJECT, "segment_config");
        Assert.assertFalse(response.isAutoMergeEnabled());
        Assert.assertFalse(response.isAutoSegmentBuildEnabled());
        Assert.assertEquals(4, response.getAutoMergeTimeRanges().size());

        response = projectService.resetProjectConfig(PROJECT, "storage_quota_config");
        Assert.assertEquals(10995116277760L, response.getStorageQuotaSize());

        response = projectService.resetProjectConfig(PROJECT, "table_exclusion_config");
        Assert.assertFalse(response.isTableExclusionEnabled());
    }

    @Test
    public void testUpdateYarnQueue() {
        final String updateTo = "q.queue";
        Assert.assertEquals("default", projectService.getProjectConfig(PROJECT).getYarnQueue());
        projectService.updateYarnQueue(PROJECT, updateTo);
        Assert.assertEquals(updateTo, projectService.getProjectConfig(PROJECT).getYarnQueue());
        Assert.assertEquals(updateTo, NProjectManager.getInstance(getTestConfig()).getProject(PROJECT).getConfig()
                .getOptional("kylin.engine.spark-conf.spark.yarn.queue", ""));
    }

    @Test
    public void testCreateProjectComputedColumnConfig() {
        // auto
        {
            getTestConfig().setProperty("kylin.metadata.semi-automatic-mode", "true");
            ProjectInstance projectInstance = new ProjectInstance();
            projectInstance.setName("project11");
            UnitOfWork.doInTransactionWithRetry(() -> {
                projectService.createProject(projectInstance.getName(), projectInstance);
                return null;
            }, projectInstance.getName());
            ProjectInstance projectInstance2 = projectManager.getProject("project11");
            Assert.assertNotNull(projectInstance2);
            Assert.assertTrue(projectInstance2.getConfig().exposeComputedColumn());
            Assert.assertTrue(projectInstance2.isSemiAutoMode());
            UnitOfWork.doInTransactionWithRetry(() -> {
                NProjectManager.getInstance(KylinConfig.getInstanceFromEnv()).dropProject("project11");
                return null;
            }, projectInstance2.getName());
        }

        // manual
        {
            getTestConfig().setProperty("kylin.metadata.semi-automatic-mode", "false");
            ProjectInstance projectInstance = new ProjectInstance();
            projectInstance.setName("project11");
            UnitOfWork.doInTransactionWithRetry(() -> {
                projectService.createProject(projectInstance.getName(), projectInstance);
                return null;
            }, projectInstance.getName());
            ProjectInstance projectInstance2 = projectManager.getProject("project11");
            Assert.assertNotNull(projectInstance2);
            Assert.assertTrue(projectInstance2.getConfig().exposeComputedColumn());
            Assert.assertTrue(projectInstance2.isExpertMode());
            UnitOfWork.doInTransactionWithRetry(() -> {
                NProjectManager.getInstance(KylinConfig.getInstanceFromEnv()).dropProject("project11");
                return null;
            }, projectInstance2.getName());
        }
    }

    @Test
    public void testUpdateProjectOwner() throws IOException {
        String project = "default";
        String owner = "test";

        // normal case
        Set<String> projectAdminUsers1 = Sets.newHashSet();
        projectAdminUsers1.add("test");
        Mockito.doReturn(projectAdminUsers1).when(accessService).getProjectAdminUsers(project);

        OwnerChangeRequest ownerChangeRequest1 = new OwnerChangeRequest();
        ownerChangeRequest1.setOwner(owner);

        projectService.updateProjectOwner(project, ownerChangeRequest1);
        ProjectInstance projectInstance = projectManager.getProject(project);
        Assert.assertEquals(owner, projectInstance.getOwner());

        // user not exists
        ownerChangeRequest1.setOwner("nonUser");
        thrown.expectMessage(
                "This user can’t be set as the project’s owner. Please select system admin, or the admin of this project.");
        projectService.updateProjectOwner(project, ownerChangeRequest1);

        // empty admin users, throw exception
        Set<String> projectAdminUsers = Sets.newHashSet();
        Mockito.doReturn(projectAdminUsers).when(accessService).getProjectAdminUsers(project);

        OwnerChangeRequest ownerChangeRequest2 = new OwnerChangeRequest();
        ownerChangeRequest2.setOwner(owner);

        thrown.expectMessage(
                "This user can’t be set as the project’s owner. Please select system admin, or the admin of this project.");
        projectService.updateProjectOwner(project, ownerChangeRequest2);
    }

    @Test
    public void testUpdateJdbcConfig() throws Exception {
        ProjectInstance projectInstance = new ProjectInstance();
        projectInstance.setName(PROJECT_JDBC);
        UnitOfWork.doInTransactionWithRetry(() -> {
            projectService.createProject(projectInstance.getName(), projectInstance);
            return null;
        }, projectInstance.getName());

        JdbcRequest jdbcRequest = new JdbcRequest();
        jdbcRequest.setAdaptor("org.apache.kylin.sdk.datasource.adaptor.H2Adaptor");
        jdbcRequest.setDialect("h2");
        jdbcRequest.setDriver("org.h2.Driver");
        jdbcRequest.setPushdownClass("org.apache.kylin.sdk.datasource.PushDownRunnerSDKImpl");
        jdbcRequest.setSourceConnector("org.apache.kylin.source.jdbc.DefaultSourceConnector");
        jdbcRequest.setUrl("jdbc:h2:mem:db");
        jdbcRequest.setPass("kylin");
        projectService.updateJdbcConfig(PROJECT_JDBC, jdbcRequest);

        ProjectInstance project = NProjectManager.getInstance(getTestConfig()).getProject(PROJECT_JDBC);
        Assert.assertEquals(ISourceAware.ID_JDBC, project.getSourceType());
        Assert.assertEquals("org.apache.kylin.sdk.datasource.PushDownRunnerSDKImpl",
                project.getOverrideKylinProps().get("kylin.query.pushdown.runner-class-name"));
        Assert.assertEquals("org.apache.kylin.sdk.datasource.PushDownRunnerSDKImpl",
                project.getOverrideKylinProps().get("kylin.query.pushdown.partition-check.runner-class-name"));
        Assert.assertEquals("org.apache.kylin.source.jdbc.DefaultSourceConnector",
                project.getOverrideKylinProps().get("kylin.source.jdbc.connector-class-name"));
        Assert.assertEquals("ENC('YeqVr9MakSFbgxEec9sBwg==')",
                project.getOverrideKylinProps().get("kylin.source.jdbc.pass"));

        Mockito.doReturn(Mockito.mock(UserDetails.class)).when(userService).loadUserByUsername(Mockito.anyString());
        Mockito.doReturn(true).when(userService).isGlobalAdmin(Mockito.any(UserDetails.class));
        List<UserProjectPermissionResponse> projectInstances = projectService
                .getProjectsFilterByExactMatchAndPermissionWrapperUserPermission(PROJECT_JDBC, true,
                        AclPermissionEnum.READ);
        Assert.assertEquals(1, projectInstances.size());
        Assert.assertEquals(HIDDEN_VALUE,
                projectInstances.get(0).getProject().getOverrideKylinProps().get("kylin.source.jdbc.pass"));
    }

    @Test
    public void testUpdateJdbcConfigCheckProjectAdminPermission() {
        Mockito.doThrow(new AccessDeniedException("Access is denied")).when(aclEvaluate)
                .checkProjectAdminPermission(PROJECT);

        Assert.assertThrows(AccessDeniedException.class,
                () -> projectService.updateJdbcConfig(PROJECT, new JdbcRequest()));
        Mockito.verify(aclEvaluate).checkProjectAdminPermission(PROJECT);
    }

    @Test
    public void testUpdateJdbcInfo() {
        ProjectInstance projectInstance = new ProjectInstance();
        projectInstance.setName(PROJECT_JDBC);
        UnitOfWork.doInTransactionWithRetry(() -> {
            projectService.createProject(projectInstance.getName(), projectInstance);
            return null;
        }, projectInstance.getName());

        JdbcSourceInfoRequest jdbcSourceInfoRequest = new JdbcSourceInfoRequest();
        jdbcSourceInfoRequest.setJdbcSourceEnable(true);
        jdbcSourceInfoRequest.setJdbcSourceName("h2");
        jdbcSourceInfoRequest.setJdbcSourceDriver("org.h2.Driver");
        jdbcSourceInfoRequest.setJdbcSourceConnectionUrl("jdbc:h2:mem:db");
        jdbcSourceInfoRequest.setJdbcSourceUser("kylin");
        jdbcSourceInfoRequest.setJdbcSourcePass("kylin");
        projectService.updateJdbcInfo(PROJECT_JDBC, jdbcSourceInfoRequest);

        ProjectInstance project = NProjectManager.getInstance(getTestConfig()).getProject(PROJECT_JDBC);
        Assert.assertEquals("ENC('YeqVr9MakSFbgxEec9sBwg==')",
                project.getOverrideKylinProps().get(KYLIN_SOURCE_JDBC_PASS_KEY));
        jdbcSourceInfoRequest.setJdbcSourcePass(HIDDEN_VALUE);
        projectService.updateJdbcInfo(PROJECT_JDBC, jdbcSourceInfoRequest);
        Assert.assertEquals(project.getOverrideKylinProps().get(KYLIN_SOURCE_JDBC_PASS_KEY), projectManager
                .getProject(PROJECT_JDBC).getOverrideKylinProps().get(KYLIN_SOURCE_JDBC_PASS_KEY));
        jdbcSourceInfoRequest = new JdbcSourceInfoRequest();
        jdbcSourceInfoRequest.setJdbcSourceEnable(true);
        jdbcSourceInfoRequest.setJdbcSourceName("h2");
        jdbcSourceInfoRequest.setJdbcSourceDriver("com.mysql.jdbc.driver");
        JdbcSourceInfoRequest finalJdbcSourceInfoRequest = jdbcSourceInfoRequest;
        Assert.assertThrows(KylinException.class,
                () -> projectService.updateJdbcInfo(PROJECT_JDBC, finalJdbcSourceInfoRequest));

        project = NProjectManager.getInstance(getTestConfig()).getProject(PROJECT_JDBC);
        Assert.assertEquals("org.h2.Driver", project.getOverrideKylinProps().get(KYLIN_SOURCE_JDBC_DRIVER_KEY));
        jdbcSourceInfoRequest = new JdbcSourceInfoRequest();
        jdbcSourceInfoRequest.setJdbcSourceEnable(false);
        jdbcSourceInfoRequest.setJdbcSourcePass("test");
        projectService.updateJdbcInfo(PROJECT_JDBC, jdbcSourceInfoRequest);

        project = NProjectManager.getInstance(getTestConfig()).getProject(PROJECT_JDBC);
        Assert.assertEquals(EncryptUtil.encryptWithPrefix("test"),
                project.getOverrideKylinProps().get(KYLIN_SOURCE_JDBC_PASS_KEY));
    }

    @Test
    public void testGenerateTempKeytab() {
        Assert.assertThrows(KylinException.class, () -> projectService.generateTempKeytab(null, null));
        MultipartFile multipartFile = new MockMultipartFile("234", new byte[] {});
        Assert.assertThrows(KylinException.class, () -> projectService.generateTempKeytab("test", multipartFile));
    }

    @Test
    public void testCheckPrincipal() {
        Message msg = MsgPicker.getMsg();
        testCheckPrincipalNormal(msg);
        testCheckPrincipalWithEmpty(msg);
        testCheckPrincipalWithFileNameLengthLimitation(msg);
        testCheckPrincipalWithIllegalPunctuationSymbols(msg);
        testCheckPrincipalWithControlCharacters(msg);
        testCheckPrincipalWithWhitespace(msg);
        testCheckPrincipalWithDot(msg);
        testCheckPrincipalWithVariousEffectiveCharacterCombinations(msg);
    }

    private void testCheckPrincipalNormal(Message msg) {
        // Test normal condition
        ProjectService.checkPrincipal("validuser", msg);
        ProjectService.checkPrincipal("user123", msg);
        ProjectService.checkPrincipal("user_name", msg);
        ProjectService.checkPrincipal("user-name", msg);
    }

    private void testCheckPrincipalWithEmpty(Message msg) {
        // Test null and empty string
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal(null, msg));
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("", msg));
    }

    private void testCheckPrincipalWithFileNameLengthLimitation(Message msg) {
        // Test length exceeds limit（MAX_FILENAME_LENGTH - TMP_KEYTAB_SUFFIX.length()）
        int maxLength = MAX_FILENAME_LENGTH - KerberosLoginManager.TMP_KEYTAB_SUFFIX.length();
        String longPrincipal = StringUtils.repeat("a", maxLength + 1);
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal(longPrincipal, msg));
        // Test boundary length (just reached limit)
        String boundaryPrincipal = StringUtils.repeat("a", maxLength);
        ProjectService.checkPrincipal(boundaryPrincipal, msg);
    }

    private void testCheckPrincipalWithIllegalPunctuationSymbols(Message msg) {
        // Test backslash and forward slash
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user\\name", msg));
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user/name", msg));

        // Test colon
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user:name", msg));

        // Test asterisks and question marks
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user*name", msg));
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user?name", msg));

        // Test double quotes and single quotes
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user\"name", msg));
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user'name", msg));

        // Test angle brackets and vertical line
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user<name", msg));
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user>name", msg));
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user|name", msg));
    }

    private void testCheckPrincipalWithControlCharacters(Message msg) {
        // Test control characters（\u0000-\u001F）
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user\u0000name", msg));
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user\u0001name", msg));
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user\u000Fname", msg));
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user\u001Fname", msg));
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user\tname", msg)); // \u0009
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user\nname", msg)); //
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user\rname", msg)); //
    }

    private void testCheckPrincipalWithWhitespace(Message msg) {
        // Test whitespace characters
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user name", msg));
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal(" username", msg));
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("username ", msg));
    }

    private void testCheckPrincipalWithDot(Message msg) {
        // Test only the case with periods.（^[.]+$）
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal(".", msg));
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("..", msg));
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("...", msg));
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("....", msg));

        // Test cases ending with a period（[.]$）
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("username.", msg));
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("user.name.", msg));
        Assert.assertThrows(KylinException.class, () -> ProjectService.checkPrincipal("a.", msg));

        // Test valid cases with dots (not all dots, not at the end)
        ProjectService.checkPrincipal("user.name", msg);
        ProjectService.checkPrincipal("user.sub.domain", msg);
        ProjectService.checkPrincipal(".validuser", msg); // 以点开头但不是全点
        ProjectService.checkPrincipal("user.123", msg);
    }

    private void testCheckPrincipalWithVariousEffectiveCharacterCombinations(Message msg) {
        // Test various effective character combinations
        ProjectService.checkPrincipal("user123", msg);
        ProjectService.checkPrincipal("user_name", msg);
        ProjectService.checkPrincipal("user-name", msg);
        ProjectService.checkPrincipal("USER", msg);
        ProjectService.checkPrincipal("User", msg);
        ProjectService.checkPrincipal("123user", msg);
        ProjectService.checkPrincipal("user123name", msg);
        ProjectService.checkPrincipal("user_123-name", msg);
        ProjectService.checkPrincipal("a", msg);
        ProjectService.checkPrincipal("A", msg);
        ProjectService.checkPrincipal("1", msg);
        ProjectService.checkPrincipal("_", msg);
        ProjectService.checkPrincipal("-", msg);
        ProjectService.checkPrincipal("u0", msg);
        ProjectService.checkPrincipal("u0000", msg);
        ProjectService.checkPrincipal("u001F", msg);
        ProjectService.checkPrincipal("1F", msg);

        // Unicode character (non-control character)
        ProjectService.checkPrincipal("用户名", msg);
        ProjectService.checkPrincipal("usuário", msg);

        // Containing Dot but Valid
        ProjectService.checkPrincipal("user.domain", msg);
        ProjectService.checkPrincipal(".user", msg);
        ProjectService.checkPrincipal("u.s.e.r", msg);
        ProjectService.checkPrincipal("u.s..e.r", msg);
        ProjectService.checkPrincipal("u.s...e.r", msg);
    }

    @Test
    public void testCleanupGarbage() throws Exception {
        QueryHistoryMetaUpdateScheduler qhMetaUpdateScheduler = QueryHistoryMetaUpdateScheduler.getInstance();
        qhMetaUpdateScheduler.init();
        projectService.cleanupGarbage(PROJECT, false);
    }

    @Test
    public void testHasProjectAdminPermission() {
        Assert.assertTrue(aclEvaluate.hasProjectAdminPermission(PROJECT));
    }

    @Test
    public void testWaitFuture() {
        FutureTask<String> futureTask = new FutureTask<>(() -> "testWaitFuture");
        futureTask.run();
        projectService.waitFuture(futureTask, 0L, "testWaitFuture1");
        projectService.waitFuture(futureTask, 5000L, "testWaitFuture2");
    }

    public void testUpdateTableExclusionRule() {
        Assert.assertFalse(NProjectManager.getProjectConfig(PROJECT).isTableExclusionEnabled());

        // update & validate
        ProjectExclusionRequest request = new ProjectExclusionRequest();
        request.setTableExclusionEnabled(true);
        projectService.updateTableExclusionRule(PROJECT, request);
        Assert.assertTrue(NProjectManager.getProjectConfig(PROJECT).isTableExclusionEnabled());
        ProjectConfigResponse projectConfig = projectService.getProjectConfig(PROJECT);
        Assert.assertTrue(projectConfig.isTableExclusionEnabled());
    }
}
