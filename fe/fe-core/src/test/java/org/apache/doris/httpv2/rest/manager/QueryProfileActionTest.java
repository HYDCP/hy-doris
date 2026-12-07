// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.httpv2.rest.manager;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.common.proc.CurrentQueryStatementsProcNode;
import org.apache.doris.httpv2.entity.ResponseBody;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.qe.ConnectContext;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import mockit.Mock;
import mockit.MockUp;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.http.ResponseEntity;

import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

class QueryProfileActionTest {
    private static final ObjectMapper REST_MAPPER = new ObjectMapper();

    @Test
    void testCurrentQueriesMergesPeerLayoutsAndSkipsInvalidResponses() throws JsonProcessingException {
        List<String> legacyColumns = withFrontend(CurrentQueryStatementsProcNode.TITLE_NAMES);
        List<String> extendedColumns = withFrontend(CurrentQueryStatementsProcNode.EXTENDED_TITLE_NAMES);
        List<String> legacyRow = Collections.nCopies(legacyColumns.size(), "legacy");
        List<String> extendedRow = Collections.nCopies(extendedColumns.size(), "extended");
        Map<String, String> peerResponses = new LinkedHashMap<>();
        peerResponses.put("extended-fe", peerResponse(extendedColumns, Collections.singletonList(extendedRow)));
        peerResponses.put("legacy-fe", peerResponse(legacyColumns, Collections.singletonList(legacyRow)));
        peerResponses.put("unknown-fe", peerResponse(Collections.singletonList("Unknown"),
                Collections.singletonList(Collections.singletonList("ignored"))));
        peerResponses.put("empty-fe", peerResponse(extendedColumns, Collections.emptyList()));
        peerResponses.put("missing-rows-fe", peerResponse(extendedColumns, null));
        peerResponses.put("null-fe", "{\"code\":0,\"data\":null}");
        peerResponses.put("invalid-fe", "{\"code\":0,\"data\":\"invalid layout\"}");

        List<String> requestedLayouts = new ArrayList<>();
        new MockUp<HttpUtils>() {
            @Mock
            List<Pair<String, Integer>> getFeList() {
                return peerResponses.keySet().stream().map(host -> Pair.of(host, 8030)).collect(Collectors.toList());
            }

            @Mock
            String doGet(String url, Map<String, String> headers) {
                URI uri = URI.create(url);
                requestedLayouts.add(uri.getQuery());
                return peerResponses.get(uri.getHost());
            }
        };

        QueryProfileAction action = new QueryProfileAction() {
            @Override
            public ActionAuthorizationInfo executeCheckPassword(HttpServletRequest request,
                    HttpServletResponse response) {
                return null;
            }

            @Override
            protected void checkGlobalAuth(UserIdentity currentUser, PrivPredicate predicate) {
            }
        };
        HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
        Mockito.when(request.getHeader(NodeAction.AUTHORIZATION)).thenReturn("test");
        ConnectContext previousContext = ConnectContext.get();
        boolean previousExtended = Config.enable_extended_current_query_stats;
        NodeAction.NodeInfo result;
        try {
            new ConnectContext().setThreadLocalInfo();
            Config.enable_extended_current_query_stats = true;
            ResponseEntity<?> response = (ResponseEntity<?>) action.currentQueries(request, null, true, false);
            result = (NodeAction.NodeInfo) ((ResponseBody<?>) response.getBody()).getData();
        } finally {
            Config.enable_extended_current_query_stats = previousExtended;
            if (previousContext == null) {
                ConnectContext.remove();
            } else {
                previousContext.setThreadLocalInfo();
            }
        }

        List<String> paddedLegacyRow = new ArrayList<>(legacyRow);
        paddedLegacyRow.addAll(Collections.nCopies(extendedColumns.size() - legacyColumns.size(), "N/A"));
        Assertions.assertEquals(extendedColumns, result.getColumnNames());
        Assertions.assertEquals(Arrays.asList(extendedRow, paddedLegacyRow), result.getRows());
        Assertions.assertEquals(peerResponses.size(), requestedLayouts.size());
        for (String query : requestedLayouts) {
            List<String> parameters = Arrays.asList(query.split("&"));
            Assertions.assertTrue(parameters.contains("is_all_node=false"));
            Assertions.assertTrue(parameters.contains("extended_stats=true"));
        }
    }

    private static List<String> withFrontend(List<String> columns) {
        List<String> result = new ArrayList<>(columns);
        result.add(0, "Frontend");
        return result;
    }

    private static String peerResponse(List<String> columns, List<List<String>> rows) throws JsonProcessingException {
        return REST_MAPPER.writeValueAsString(new ResponseBody<NodeAction.NodeInfo>().data(
                new NodeAction.NodeInfo(columns, rows)));
    }
}
