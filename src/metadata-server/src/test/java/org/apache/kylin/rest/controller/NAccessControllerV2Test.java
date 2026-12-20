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
package org.apache.kylin.rest.controller;

import static org.apache.kylin.common.constant.HttpConstant.HTTP_VND_APACHE_KYLIN_V2_JSON;

import java.util.Collections;
import java.util.List;

import org.apache.kylin.common.persistence.RootPersistentEntity;
import org.apache.kylin.common.util.NLocalFileMetadataTestCase;
import org.apache.kylin.guava30.shaded.common.collect.Lists;
import org.apache.kylin.metadata.project.NProjectManager;
import org.apache.kylin.metadata.project.ProjectInstance;
import org.apache.kylin.metadata.user.ManagedUser;
import org.apache.kylin.rest.config.AppConfig;
import org.apache.kylin.rest.constant.Constant;
import org.apache.kylin.rest.controller.v2.NAccessControllerV2;
import org.apache.kylin.rest.response.AccessEntryResponse;
import org.apache.kylin.rest.response.OpenAccessGroupResponse;
import org.apache.kylin.rest.response.OpenAccessUserResponse;
import org.apache.kylin.rest.security.AclEntityType;
import org.apache.kylin.rest.service.AccessService;
import org.apache.kylin.rest.service.AclTCRService;
import org.apache.kylin.rest.service.IUserGroupService;
import org.apache.kylin.rest.service.ProjectService;
import org.apache.kylin.rest.service.UserService;
import org.apache.kylin.rest.util.AclEvaluate;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.springframework.http.MediaType;
import org.springframework.security.acls.domain.GrantedAuthoritySid;
import org.springframework.security.acls.domain.PrincipalSid;
import org.springframework.security.authentication.TestingAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.result.MockMvcResultMatchers;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

public class NAccessControllerV2Test extends NLocalFileMetadataTestCase {

    private MockMvc mockMvc;

    @Mock
    private AccessService accessService;

    @Mock
    private UserService userService;

    @Mock
    private AclTCRService aclTCRService;

    @Mock
    private AclEvaluate aclEvaluate;

    @Mock
    private ProjectService projectService;

    @Mock
    private IUserGroupService userGroupService;

    @InjectMocks
    private NAccessControllerV2 nAccessControllerV2 = Mockito.spy(new NAccessControllerV2());

    private final Authentication authentication = new TestingAuthenticationToken("ADMIN", "ADMIN", Constant.ROLE_ADMIN);

    @Before
    public void setup() {
        MockitoAnnotations.initMocks(this);
        mockMvc = MockMvcBuilders.standaloneSetup(nAccessControllerV2) //
                .setMessageConverters(new AppConfig().mappingJackson2HttpMessageConverter())
                .defaultRequest(MockMvcRequestBuilders.get("/")).build();

        SecurityContextHolder.getContext().setAuthentication(authentication);
        createTestMetadata();
    }

    @After
    public void tearDown() {
        SecurityContextHolder.clearContext();
        cleanupTestMetadata();
    }

    @Test
    public void testGetAllAccessEntitiesOfUser() throws Exception {
        String userName = "ADMIN";
        Mockito.when(accessService.getGrantedProjectsOfUser(userName)).thenReturn(Lists.newArrayList("default"));
        Mockito.when(userService.userExists(userName)).thenReturn(Boolean.TRUE);
        Mockito.when(aclTCRService.getAuthorizedTables("default", userName)).thenReturn(Lists.newArrayList());

        mockMvc.perform(MockMvcRequestBuilders.get("/api/access/{userName:.+}", userName)
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.parseMediaType(HTTP_VND_APACHE_KYLIN_V2_JSON)))
                .andExpect(MockMvcResultMatchers.status().isOk()).andReturn();

        Mockito.verify(nAccessControllerV2).getAllAccessEntitiesOfUser(userName);
    }

    @Test
    public void testSystemAdminCanListAndFilterFullDirectory() throws Exception {
        ManagedUser first = new ManagedUser("first", "unused", false, Collections.emptyList());
        ManagedUser second = new ManagedUser("second", "unused", false, Collections.emptyList());
        Mockito.when(userService.listUsers()).thenReturn(Lists.newArrayList(first, second));
        Mockito.when(userGroupService.getAllUserGroups()).thenReturn(Lists.newArrayList("firstGroup", "secondGroup"));
        Mockito.when(userGroupService.getGroupMembersByName("secondGroup")).thenReturn(Collections.singletonList(second));

        mockMvc.perform(MockMvcRequestBuilders.get("/api/access/all/users").contentType(MediaType.APPLICATION_JSON)
                .param("pageOffset", "1").param("pageSize", "1")
                .accept(MediaType.parseMediaType(HTTP_VND_APACHE_KYLIN_V2_JSON)))
                .andExpect(MockMvcResultMatchers.status().isOk())
                .andExpect(MockMvcResultMatchers.jsonPath("$.data.size").value(2))
                .andExpect(MockMvcResultMatchers.jsonPath("$.data.users.length()").value(1))
                .andExpect(MockMvcResultMatchers.jsonPath("$.data.users[0].username").value("second"))
                .andExpect(MockMvcResultMatchers.jsonPath("$.data.users[0].password").doesNotExist());
        mockMvc.perform(MockMvcRequestBuilders.get("/api/access/all/groups").contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.parseMediaType(HTTP_VND_APACHE_KYLIN_V2_JSON)))
                .andExpect(MockMvcResultMatchers.status().isOk())
                .andExpect(MockMvcResultMatchers.jsonPath("$.data.size").value(2));

        OpenAccessUserResponse users = nAccessControllerV2.getAllAccessUsers("default", "SECOND", 0, 10).getData();
        Assert.assertEquals(Collections.singletonList(second), users.getUsers());
        OpenAccessGroupResponse groups = nAccessControllerV2.getAllAccessGroups("default", "secondGroup", 0, 10)
                .getData();
        Assert.assertEquals(1, groups.getSize());
        Assert.assertEquals("secondGroup", groups.getGroups().get(0).getFirst());
        Assert.assertEquals(Integer.valueOf(1), groups.getGroups().get(0).getSecond());
        Mockito.verifyNoInteractions(aclEvaluate, accessService);
    }

    @Test
    public void testProjectScopedDirectoryListsAndFilters() throws Exception {
        SecurityContextHolder.getContext().setAuthentication(new TestingAuthenticationToken("reader", "unused"));
        String project = "default";
        ProjectInstance projectInstance = NProjectManager.getInstance(getTestConfig()).getProject(project);
        Mockito.when(aclEvaluate.hasProjectReadPermission(projectInstance)).thenReturn(true);
        Mockito.when(aclEvaluate.hasProjectAdminPermission(project)).thenReturn(true);
        Mockito.when(projectService.getReadableProjects(project, true))
                .thenReturn(Collections.singletonList(projectInstance));
        RootPersistentEntity aclEntity = Mockito.mock(RootPersistentEntity.class);
        AccessEntryResponse userEntry = Mockito.mock(AccessEntryResponse.class);
        AccessEntryResponse groupEntry = Mockito.mock(AccessEntryResponse.class);
        ManagedUser user = new ManagedUser("visibleUser", "unused", false, Collections.emptyList());
        Mockito.when(userEntry.getSid()).thenReturn(new PrincipalSid(user.getUsername()));
        Mockito.when(groupEntry.getSid()).thenReturn(new GrantedAuthoritySid("visibleGroup"));
        Mockito.when(userService.loadUserByUsername(user.getUsername())).thenReturn(user);
        Mockito.when(userGroupService.getGroupMembersByName("visibleGroup")).thenReturn(Collections.singletonList(user));
        Mockito.when(accessService.getAclEntity(AclEntityType.PROJECT_INSTANCE, projectInstance.getUuid()))
                .thenReturn(aclEntity);
        Mockito.when(accessService.generateAceResponsesByFuzzMatching(aclEntity, null, false))
                .thenReturn(Lists.newArrayList(userEntry, groupEntry));

        List<ManagedUser> expectedUsers = Collections.singletonList(user);
        Assert.assertEquals(expectedUsers, nAccessControllerV2.getAllAccessUsers(null, null, 0, 10).getData().getUsers());
        Assert.assertEquals(expectedUsers,
                nAccessControllerV2.getAllAccessUsers(project, "VISIBLEUSER", 0, 10).getData().getUsers());
        Assert.assertEquals(1, nAccessControllerV2.getAllAccessGroups(null, null, 0, 10).getData().getSize());
        Assert.assertEquals(1, nAccessControllerV2.getAllAccessGroups(project, "visibleGroup", 0, 10).getData().getSize());
        Assert.assertEquals(0, nAccessControllerV2.getAllAccessUsers(project, "otherUser", 0, 10).getData().getSize());
        Assert.assertEquals(0, nAccessControllerV2.getAllAccessGroups(project, "otherGroup", 0, 10).getData().getSize());
        Mockito.verify(userService, Mockito.never()).listUsers();
        Mockito.verify(userService, Mockito.never()).loadUserByUsername("otherUser");
        Mockito.verify(userGroupService, Mockito.never()).getAllUserGroups();
        Mockito.verify(userGroupService, Mockito.never()).getGroupMembersByName("otherGroup");
    }

    @Test
    public void testDirectoryIsEmptyWithoutProjectAccess() throws Exception {
        SecurityContextHolder.getContext().setAuthentication(new TestingAuthenticationToken("reader", "unused"));
        for (String project : Lists.newArrayList(null, "default", "unknown-project")) {
            Assert.assertEquals(0, nAccessControllerV2.getAllAccessUsers(project, "someUser", 0, 10).getData().getSize());
            Assert.assertEquals(0,
                    nAccessControllerV2.getAllAccessGroups(project, "someGroup", 0, 10).getData().getSize());
        }
        Mockito.verifyNoInteractions(accessService, userService, userGroupService);
    }

}
