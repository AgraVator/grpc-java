/*
 * Copyright 2026 The gRPC Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.grpc.xds;

import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static io.grpc.xds.CompositeFilterTestHelpers.COMPOSITE_FLAG;
import static io.grpc.xds.CompositeFilterTestHelpers.celMatcher;
import static io.grpc.xds.CompositeFilterTestHelpers.child;
import static io.grpc.xds.CompositeFilterTestHelpers.compositeAny;
import static io.grpc.xds.CompositeFilterTestHelpers.denyAllRbac;
import static io.grpc.xds.CompositeFilterTestHelpers.execute;
import static io.grpc.xds.CompositeFilterTestHelpers.executeAction;
import static io.grpc.xds.CompositeFilterTestHelpers.executeChain;
import static io.grpc.xds.CompositeFilterTestHelpers.executeSampled;
import static io.grpc.xds.CompositeFilterTestHelpers.executeSampledChain;
import static io.grpc.xds.CompositeFilterTestHelpers.faultAbort;
import static io.grpc.xds.CompositeFilterTestHelpers.headerMatcher;
import static io.grpc.xds.CompositeFilterTestHelpers.headerTree;
import static io.grpc.xds.CompositeFilterTestHelpers.headers;
import static io.grpc.xds.CompositeFilterTestHelpers.matcherList;
import static io.grpc.xds.CompositeFilterTestHelpers.nested;
import static io.grpc.xds.CompositeFilterTestHelpers.nestedCompositeAny;
import static io.grpc.xds.CompositeFilterTestHelpers.perRouteAny;
import static io.grpc.xds.CompositeFilterTestHelpers.perRouteAnyRunning;
import static io.grpc.xds.CompositeFilterTestHelpers.percent;
import static io.grpc.xds.CompositeFilterTestHelpers.skip;
import static io.grpc.xds.CompositeFilterTestHelpers.unaryStatus;
import static io.grpc.xds.CompositeFilterTestHelpers.withSystemProperty;
import static org.junit.Assert.assertThrows;

import com.github.xds.type.matcher.v3.Matcher;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.SettableFuture;
import com.google.protobuf.Any;
import com.google.protobuf.UInt32Value;
import com.google.protobuf.util.Durations;
import io.envoyproxy.envoy.config.core.v3.Address;
import io.envoyproxy.envoy.config.core.v3.AggregatedConfigSource;
import io.envoyproxy.envoy.config.core.v3.ConfigSource;
import io.envoyproxy.envoy.config.core.v3.SocketAddress;
import io.envoyproxy.envoy.config.core.v3.TrafficDirection;
import io.envoyproxy.envoy.config.listener.v3.ApiListener;
import io.envoyproxy.envoy.config.listener.v3.FilterChain;
import io.envoyproxy.envoy.config.listener.v3.FilterChainMatch;
import io.envoyproxy.envoy.config.listener.v3.Listener;
import io.envoyproxy.envoy.config.rbac.v3.Permission;
import io.envoyproxy.envoy.config.rbac.v3.Policy;
import io.envoyproxy.envoy.config.rbac.v3.Principal;
import io.envoyproxy.envoy.config.route.v3.NonForwardingAction;
import io.envoyproxy.envoy.config.route.v3.Route;
import io.envoyproxy.envoy.config.route.v3.RouteAction;
import io.envoyproxy.envoy.config.route.v3.RouteConfiguration;
import io.envoyproxy.envoy.config.route.v3.RouteMatch;
import io.envoyproxy.envoy.config.route.v3.VirtualHost;
import io.envoyproxy.envoy.config.route.v3.WeightedCluster;
import io.envoyproxy.envoy.extensions.filters.common.fault.v3.FaultDelay;
import io.envoyproxy.envoy.extensions.filters.http.composite.v3.ExecuteFilterAction;
import io.envoyproxy.envoy.extensions.filters.http.composite.v3.FilterChainConfiguration;
import io.envoyproxy.envoy.extensions.filters.http.fault.v3.FaultAbort;
import io.envoyproxy.envoy.extensions.filters.http.fault.v3.HTTPFault;
import io.envoyproxy.envoy.extensions.filters.http.rbac.v3.RBAC;
import io.envoyproxy.envoy.extensions.filters.http.rbac.v3.RBACPerRoute;
import io.envoyproxy.envoy.extensions.filters.http.router.v3.Router;
import io.envoyproxy.envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager;
import io.envoyproxy.envoy.extensions.filters.network.http_connection_manager.v3.HttpFilter;
import io.envoyproxy.envoy.extensions.filters.network.http_connection_manager.v3.Rds;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientInterceptors;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.InsecureServerCredentials;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import io.grpc.testing.GrpcCleanupRule;
import io.grpc.testing.protobuf.SimpleRequest;
import io.grpc.testing.protobuf.SimpleResponse;
import io.grpc.testing.protobuf.SimpleServiceGrpc;
import io.grpc.xds.CompositeFilterTestHelpers.CompositeFlagRule;
import io.grpc.xds.CompositeFilterTestHelpers.EchoService;
import io.grpc.xds.CompositeFilterTestHelpers.PropertyScope;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * End-to-end tests of the composite filter (gRFC A103) through a real xDS control plane: real
 * LDS/RDS parsing, the real {@code XdsNameResolver} and {@code XdsServerWrapper}, and real nested
 * {@link FaultFilter} (client) and {@link RbacFilter} (server) filters on real gRPC channels and
 * servers.
 */
@RunWith(JUnit4.class)
public class CompositeFilterEnd2EndTest {
  private static final String SERVER_HOST = "test-server";
  private static final String CLIENT_RDS = "route-config.googleapis.com";
  private static final String SERVER_RDS = "server-route-config";
  private static final String SERVER_LISTENER_NAME =
      "grpc/server?udpa.resource.listening_address=";
  private static final String CLUSTER = "cluster0";
  private static final String COMPOSITE = "composite";
  private static final String UNARY_PATH = "/grpc.testing.SimpleService/UnaryRpc";
  private static final String SERVER_STREAMING_PATH =
      "/grpc.testing.SimpleService/ServerStreamingRpc";
  private static final String ROUTE = "x-route";
  private static final String INNER = "x-inner";
  private static final String TREE = "x-tree";
  private static final String NO_MATCH = "no match found in composite filter";
  private static final String FAULT = "RPC terminated due to fault injection";
  private static final String DENIED = "Access Denied";

  @Rule(order = 0) public final ControlPlaneRule controlPlane = new ControlPlaneRule();
  @Rule(order = 1) public final CompositeFlagRule compositeFlag = new CompositeFlagRule();
  @Rule(order = 2) public final GrpcCleanupRule cleanup = new GrpcCleanupRule();

  private final EchoService backend = new EchoService();
  private Server backendServer;

  // -----------------------------------------------------------------------------------------------
  // Client E2E (real ControlPlaneRule + XdsNameResolver + CompositeFilter + FaultFilter)
  // -----------------------------------------------------------------------------------------------

  @Test
  public void client_multiBranch_streaming_andConcurrency() throws Exception {
    Any innerComposite = compositeAny(matcherList(headerMatcher(
        INNER, "run", execute("inner-abort", faultAbort(Status.Code.RESOURCE_EXHAUSTED)))));

    Matcher exactTree = headerTree(TREE, false,
        ImmutableMap.of("exact-hit", execute("tree-exact", faultAbort(Status.Code.OUT_OF_RANGE))),
        execute("tree-exact-fallback", faultAbort(Status.Code.DATA_LOSS)));
    Matcher prefixTree = headerTree(TREE, true,
        ImmutableMap.of(
            "/api/v1", execute("tree-prefix-long", faultAbort(Status.Code.UNIMPLEMENTED)),
            "/api", skip()),
        execute("tree-prefix-fallback", faultAbort(Status.Code.FAILED_PRECONDITION)));

    Matcher rootMatcher = matcherList(
        headerMatcher(ROUTE, "skip", skip()),
        headerMatcher(ROUTE, "abort", execute("abort", faultAbort(Status.Code.ABORTED))),
        headerMatcher(ROUTE, "empty-chain", executeAction(ExecuteFilterAction.newBuilder()
            .setFilterChain(FilterChainConfiguration.getDefaultInstance()).build())),
        headerMatcher(ROUTE, "chain-order", executeChain(
            child("first-noop", neverAbort()),
            child("second-abort", faultAbort(Status.Code.ALREADY_EXISTS)),
            child("third-abort", faultAbort(Status.Code.INTERNAL)))),
        headerMatcher(ROUTE, "nested-composite", execute("inner", innerComposite)),
        headerMatcher(ROUTE, "exact-tree", nested(exactTree)),
        headerMatcher(ROUTE, "prefix-tree", nested(prefixTree)),
        headerMatcher(ROUTE, "sample-0", executeSampled("s0", 0, faultAbort(Status.Code.INTERNAL))),
        headerMatcher(ROUTE, "sample-100",
            executeSampled("s100", 100, faultAbort(Status.Code.DEADLINE_EXCEEDED))),
        headerMatcher(ROUTE, "wrong-side-rbac", execute("rbac-on-client", denyAllRbac())),
        headerMatcher(ROUTE, "wrong-side-zero", executeSampled("rbac-zero", 0, denyAllRbac())),
        headerMatcher(ROUTE, "wrong-side-chain-zero", executeSampledChain(0,
            child("fault-zero", faultAbort(Status.Code.INTERNAL)),
            child("rbac-chain-zero", denyAllRbac()))),
        celMatcher(
            "request.url_path == '" + UNARY_PATH + "' && request.method == 'POST'"
                + " && request.host == '" + SERVER_HOST + "'"
                + " && request.headers['x-cel'] == 'hit'",
            execute("cel-abort", faultAbort(Status.Code.PERMISSION_DENIED))),
        celMatcher("request.url_path == '" + SERVER_STREAMING_PATH + "'", skip()));

    pushClientConfig(routeConfig(catchAllRoute()), compositeHttpFilter(rootMatcher, false));
    ManagedChannel channel = xdsChannel();

    assertCases(channel, backend, new Object[][] {
        {"skip action", headers(ROUTE, "skip"), Status.Code.OK, null},
        {"single fault abort", headers(ROUTE, "abort"), Status.Code.ABORTED, FAULT},
        {"empty filter_chain passthrough", headers(ROUTE, "empty-chain"), Status.Code.OK, null},
        {"filter_chain executes in order",
            headers(ROUTE, "chain-order"), Status.Code.ALREADY_EXISTS, FAULT},
        {"nested composite hit",
            headers(ROUTE, "nested-composite", INNER, "run"),
            Status.Code.RESOURCE_EXHAUSTED, FAULT},
        {"nested composite miss -> UNAVAILABLE",
            headers(ROUTE, "nested-composite", INNER, "miss"), Status.Code.UNAVAILABLE, NO_MATCH},
        {"exact matcher_tree hit",
            headers(ROUTE, "exact-tree", TREE, "exact-hit"), Status.Code.OUT_OF_RANGE, FAULT},
        {"exact matcher_tree on_no_match",
            headers(ROUTE, "exact-tree", TREE, "other"), Status.Code.DATA_LOSS, FAULT},
        {"prefix matcher_tree longest hit",
            headers(ROUTE, "prefix-tree", TREE, "/api/v1/users"), Status.Code.UNIMPLEMENTED, FAULT},
        {"prefix matcher_tree shorter hit (skip)",
            headers(ROUTE, "prefix-tree", TREE, "/api/v2"), Status.Code.OK, null},
        {"prefix matcher_tree on_no_match",
            headers(ROUTE, "prefix-tree", TREE, "/other"), Status.Code.FAILED_PRECONDITION, FAULT},
        {"sample_percent=0 skips fault", headers(ROUTE, "sample-0"), Status.Code.OK, null},
        {"sample_percent=100 executes fault",
            headers(ROUTE, "sample-100"), Status.Code.DEADLINE_EXCEEDED, FAULT},
        {"wrong-side RBAC on client fails UNAVAILABLE",
            headers(ROUTE, "wrong-side-rbac"),
            Status.Code.UNAVAILABLE, "Filter rbac-on-client is not supported on client side"},
        {"sample_percent=0 with wrong-side RBAC passes through OK",
            headers(ROUTE, "wrong-side-zero"), Status.Code.OK, null},
        {"sample_percent=0 with [Fault, RBAC] chain passes through OK",
            headers(ROUTE, "wrong-side-chain-zero"), Status.Code.OK, null},
        {"CEL matcher sees path/method/host/headers",
            headers("x-cel", "hit"), Status.Code.PERMISSION_DENIED, FAULT},
        {"unmatched RPC fails UNAVAILABLE", new Metadata(), Status.Code.UNAVAILABLE, NO_MATCH},
    });

    // Streaming RPCs: server-streaming matched by CEL path -> OK; bidi matched by skip -> OK.
    assertThat(serverStreamingStatus(channel)).isEqualTo(Status.OK);
    assertThat(bidiStatus(ClientInterceptors.intercept(
        channel, MetadataUtils.newAttachHeadersInterceptor(headers(ROUTE, "skip")))))
        .isEqualTo(Status.OK);

    // Concurrent RPCs hitting distinct branches simultaneously.
    ExecutorService pool = Executors.newFixedThreadPool(4);
    try {
      CountDownLatch go = new CountDownLatch(1);
      List<Future<Status>> futures = Arrays.asList(
          pool.submit(awaiting(go, () -> unaryStatus(channel, headers(ROUTE, "skip")))),
          pool.submit(awaiting(go, () -> unaryStatus(channel, headers(ROUTE, "abort")))),
          pool.submit(awaiting(go, () -> unaryStatus(channel, headers(ROUTE, "wrong-side-rbac")))),
          pool.submit(awaiting(go, () -> unaryStatus(channel, new Metadata()))));
      go.countDown();
      assertThat(futures.get(0).get(10, TimeUnit.SECONDS)).isEqualTo(Status.OK);
      assertThat(futures.get(1).get(10, TimeUnit.SECONDS).getCode()).isEqualTo(Status.Code.ABORTED);
      assertThat(futures.get(2).get(10, TimeUnit.SECONDS).getCode())
          .isEqualTo(Status.Code.UNAVAILABLE);
      assertThat(futures.get(3).get(10, TimeUnit.SECONDS).getCode())
          .isEqualTo(Status.Code.UNAVAILABLE);
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  public void client_overridePrecedence_andNestedFiltersIgnoreOverrides() throws Exception {
    // Top-level composite has unset xds_matcher (passthrough when no override applies).
    // Route 1: no override -> inherits vhost override (ABORTED).
    // Route 2: route override (FAILED_PRECONDITION) overrides vhost; also supplies a per-route
    //          HTTPFault override under nested child's name ("nested-fault"), which the nested
    //          FaultFilter MUST ignore per A103!
    // Route 3: weighted-cluster override (DATA_LOSS) overrides route override.
    // Vhost 2 (passthrough): no override -> top-level unset matcher passes through OK.
    Route routeVhostInherited = pathRoute(UNARY_PATH)
        .setMatch(RouteMatch.newBuilder()
            .setPath(UNARY_PATH)
            .addHeaders(exactHeader(ROUTE, "vhost")))
        .build();
    Route routeLevelOverride = pathRoute(UNARY_PATH)
        .setMatch(RouteMatch.newBuilder()
            .setPath(UNARY_PATH)
            .addHeaders(exactHeader(ROUTE, "route")))
        .putTypedPerFilterConfig(COMPOSITE, perRouteAnyRunning(
            execute("nested-fault", faultAbort(Status.Code.FAILED_PRECONDITION))))
        .putTypedPerFilterConfig("nested-fault", neverAbort())
        .build();
    Route weightLevelOverride = Route.newBuilder()
        .setMatch(RouteMatch.newBuilder()
            .setPath(UNARY_PATH)
            .addHeaders(exactHeader(ROUTE, "weight")))
        .setRoute(RouteAction.newBuilder()
            .setWeightedClusters(WeightedCluster.newBuilder()
                .addClusters(WeightedCluster.ClusterWeight.newBuilder()
                    .setName(CLUSTER)
                    .setWeight(UInt32Value.of(100))
                    .putTypedPerFilterConfig(COMPOSITE, perRouteAnyRunning(
                        execute("wt-fault", faultAbort(Status.Code.DATA_LOSS)))))))
        .putTypedPerFilterConfig(COMPOSITE, perRouteAnyRunning(skip()))
        .build();
    Route passthroughRoute = pathRoute(UNARY_PATH)
        .setMatch(RouteMatch.newBuilder()
            .setPath(UNARY_PATH)
            .addHeaders(exactHeader(ROUTE, "top-passthrough")))
        .putTypedPerFilterConfig(COMPOSITE, perRouteAnyRunning(skip()))
        .build();

    VirtualHost vhost = VirtualHost.newBuilder()
        .setName("vhost")
        .addDomains(SERVER_HOST)
        .putTypedPerFilterConfig(COMPOSITE,
            perRouteAnyRunning(execute("vh-fault", faultAbort(Status.Code.ABORTED))))
        .addRoutes(routeVhostInherited)
        .addRoutes(routeLevelOverride)
        .addRoutes(weightLevelOverride)
        .addRoutes(passthroughRoute)
        .build();

    pushClientConfig(
        RouteConfiguration.newBuilder().setName(CLIENT_RDS).addVirtualHosts(vhost).build(),
        compositeHttpFilter(/* matcher= */ null, false));
    ManagedChannel channel = xdsChannel();

    assertCases(channel, backend, new Object[][] {
        {"vhost override applies when route has none",
            headers(ROUTE, "vhost"), Status.Code.ABORTED, FAULT},
        {"route override beats vhost AND nested FaultFilter ignores per-route HTTPFault override",
            headers(ROUTE, "route"), Status.Code.FAILED_PRECONDITION, FAULT},
        {"weighted-cluster override beats route override",
            headers(ROUTE, "weight"), Status.Code.DATA_LOSS, FAULT},
        {"route skip override passes through OK",
            headers(ROUTE, "top-passthrough"), Status.Code.OK, null},
    });

    // Also verify top-level unset xds_matcher passes through OK when NO override is present at all.
    pushClientConfig(routeConfig(catchAllRoute()), compositeHttpFilter(/* matcher= */ null, false));
    awaitStatus(() -> unaryStatus(channel, new Metadata()), Status.Code.OK, null);
  }

  @Test
  public void client_nestedCompositeDepth8_executesAtRuntime() throws Exception {
    Matcher leafMatcher = matcherList(
        headerMatcher("x-hit", "yes",
            execute("leaf-fault", faultAbort(Status.Code.RESOURCE_EXHAUSTED))),
        headerMatcher("x-hit", "no", skip()));
    Any depth8 = nestedCompositeAny(8, nested(leafMatcher));
    HttpFilter filter = HttpFilter.newBuilder().setName(COMPOSITE).setTypedConfig(depth8).build();

    pushClientConfig(routeConfig(catchAllRoute()), filter);
    ManagedChannel channel = xdsChannel();

    assertCases(channel, backend, new Object[][] {
        {"depth=8 matched branch aborts",
            headers("x-hit", "yes"), Status.Code.RESOURCE_EXHAUSTED, FAULT},
        {"depth=8 skip branch succeeds", headers("x-hit", "no"), Status.Code.OK, null},
    });
  }

  @Test
  public void client_liveUpdate_andTeardown() throws Exception {
    pushClientConfig(routeConfig(catchAllRoute()),
        compositeHttpFilter(matcherList(
            headerMatcher(ROUTE, "live", execute("f", faultAbort(Status.Code.ABORTED)))), false));
    ManagedChannel channel = xdsChannel();

    assertThat(unaryStatus(channel, headers(ROUTE, "live")).getCode())
        .isEqualTo(Status.Code.ABORTED);

    // Live RDS update switches composite to FaultDelay + skip on another branch.
    Route updatedRoute = catchAllRoute().toBuilder()
        .putTypedPerFilterConfig(COMPOSITE, perRouteAny(matcherList(
            headerMatcher(ROUTE, "live", execute("delay", faultDelay(50))),
            headerMatcher(ROUTE, "alt", skip()))))
        .build();
    controlPlane.setRdsConfig(CLIENT_RDS, routeConfig(updatedRoute));
    awaitStatus(() -> unaryStatus(channel, headers(ROUTE, "live")), Status.Code.OK, null);
    int callsBeforeAlt = backend.calls.get();
    assertThat(unaryStatus(channel, headers(ROUTE, "alt"))).isEqualTo(Status.OK);
    assertThat(backend.calls.get() - callsBeforeAlt).isEqualTo(1);

    // Clean teardown.
    channel.shutdownNow();
    assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  public void client_siblingFilterAfterComposite() throws Exception {
    HttpFilter siblingFault = HttpFilter.newBuilder()
        .setName("sibling-fault")
        .setTypedConfig(faultAbort(Status.Code.INTERNAL))
        .build();
    Matcher matcher = matcherList(
        headerMatcher(ROUTE, "skip", skip()),
        headerMatcher(ROUTE, "abort", execute("inner-abort", faultAbort(Status.Code.ABORTED))));
    pushClientConfig(routeConfig(catchAllRoute()),
        compositeHttpFilter(matcher, false), siblingFault);
    ManagedChannel channel = xdsChannel();

    // Composite skips -> sibling top-level FaultFilter runs (INTERNAL).
    assertCases(channel, backend, new Object[][] {
        {"composite skip runs sibling fault", headers(ROUTE, "skip"), Status.Code.INTERNAL, FAULT},
        {"composite abort short-circuits before sibling",
            headers(ROUTE, "abort"), Status.Code.ABORTED, FAULT},
    });
  }

  @Test
  public void client_flagUnset_optionalCompositeIsSkipped() throws Exception {
    assertClientFlagOffOptionalSkipped(null);
  }

  @Test
  public void client_flagFalse_optionalCompositeIsSkipped() throws Exception {
    assertClientFlagOffOptionalSkipped("false");
  }

  @Test
  public void client_flagUnset_requiredCompositeIsNacked() throws Exception {
    assertClientFlagOffRequiredNacked(null);
  }

  @Test
  public void client_flagFalse_requiredCompositeIsNacked() throws Exception {
    assertClientFlagOffRequiredNacked("false");
  }

  private void assertClientFlagOffOptionalSkipped(@Nullable String flagVal) throws Exception {
    try (PropertyScope unused = withSystemProperty(COMPOSITE_FLAG, flagVal)) {
      pushClientConfig(routeConfig(catchAllRoute()),
          compositeHttpFilter(
              matcherList(headerMatcher(ROUTE, "x",
                  execute("f", faultAbort(Status.Code.ABORTED)))),
              /* isOptional= */ true));
      ManagedChannel optionalChannel = xdsChannel();
      int before = backend.calls.get();
      assertWithMessage("flag=%s optional", flagVal)
          .that(unaryStatus(optionalChannel, headers(ROUTE, "x"))).isEqualTo(Status.OK);
      assertThat(backend.calls.get() - before).isEqualTo(1);
    }
  }

  private void assertClientFlagOffRequiredNacked(@Nullable String flagVal) throws Exception {
    try (PropertyScope unused = withSystemProperty(COMPOSITE_FLAG, flagVal)) {
      pushClientConfig(routeConfig(catchAllRoute()),
          compositeHttpFilter(
              matcherList(headerMatcher(ROUTE, "x", skip())),
              /* isOptional= */ false));
      ManagedChannel requiredChannel = xdsChannel();
      Status status = unaryStatus(requiredChannel, headers(ROUTE, "x"));
      assertWithMessage("flag=%s required: %s", flagVal, status)
          .that(status.getCode()).isEqualTo(Status.Code.UNAVAILABLE);
      assertWithMessage("flag=%s required description", flagVal)
          .that(status.getDescription()).contains("HttpFilter [" + COMPOSITE + "]");
      assertWithMessage("flag=%s required description", flagVal)
          .that(status.getDescription()).contains("is required but unsupported for client");
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Server E2E (real ControlPlaneRule + XdsServerBuilder/XdsServerWrapper + CompositeFilter + RBAC)
  // -----------------------------------------------------------------------------------------------

  @Test
  public void server_multiBranch_andStreaming() throws Exception {
    Any innerComposite = compositeAny(matcherList(
        headerMatcher(INNER, "deny", execute("inner-deny", denyAllRbac())),
        headerMatcher(INNER, "allow", skip())));
    Matcher exactTree = headerTree(TREE, false,
        ImmutableMap.of("ok", skip()),
        execute("tree-deny", denyAllRbac()));
    Matcher prefixTree = headerTree(TREE, true,
        ImmutableMap.of(
            "/admin", execute("admin-deny", denyAllRbac()),
            "/", skip()),
        execute("prefix-fallback", denyAllRbac()));

    Matcher rootMatcher = matcherList(
        headerMatcher(ROUTE, "skip", skip()),
        headerMatcher(ROUTE, "deny", execute("deny", denyAllRbac())),
        headerMatcher(ROUTE, "empty-chain", executeAction(ExecuteFilterAction.newBuilder()
            .setFilterChain(FilterChainConfiguration.getDefaultInstance()).build())),
        headerMatcher(ROUTE, "chain-deny", executeChain(
            child("allow-all", allowAllRbac()),
            child("deny-all", denyAllRbac()))),
        headerMatcher(ROUTE, "nested", execute("inner", innerComposite)),
        headerMatcher(ROUTE, "exact-tree", nested(exactTree)),
        headerMatcher(ROUTE, "prefix-tree", nested(prefixTree)),
        headerMatcher(ROUTE, "sample-0", executeSampled("s0", 0, denyAllRbac())),
        headerMatcher(ROUTE, "wrong-side-fault",
            execute("fault-on-server", faultAbort(Status.Code.ABORTED))),
        headerMatcher(ROUTE, "wrong-side-zero",
            executeSampled("fault-zero", 0, faultAbort(Status.Code.ABORTED))),
        headerMatcher(ROUTE, "wrong-side-chain-zero", executeSampledChain(0,
            child("rbac-zero", denyAllRbac()),
            child("fault-chain-zero", faultAbort(Status.Code.ABORTED)))),
        celMatcher(
            "request.url_path == '" + UNARY_PATH + "' && request.method == 'POST'"
                + " && request.headers['x-cel'] == 'deny'",
            execute("cel-deny", denyAllRbac())),
        celMatcher("request.url_path == '" + SERVER_STREAMING_PATH + "'", skip()));

    EchoService service = new EchoService();
    Server server = startXdsServer(
        service, serverRouteConfig(serverCatchAllRoute()), compositeHttpFilter(rootMatcher, false));
    ManagedChannel channel = directChannel(server);

    assertCases(channel, service, new Object[][] {
        {"skip allows RPC", headers(ROUTE, "skip"), Status.Code.OK, null},
        {"RBAC denies RPC", headers(ROUTE, "deny"), Status.Code.PERMISSION_DENIED, DENIED},
        {"empty filter_chain allows RPC", headers(ROUTE, "empty-chain"), Status.Code.OK, null},
        {"filter_chain allow-then-deny denies RPC",
            headers(ROUTE, "chain-deny"), Status.Code.PERMISSION_DENIED, DENIED},
        {"nested composite deny",
            headers(ROUTE, "nested", INNER, "deny"), Status.Code.PERMISSION_DENIED, DENIED},
        {"nested composite allow",
            headers(ROUTE, "nested", INNER, "allow"), Status.Code.OK, null},
        {"exact tree hit allows", headers(ROUTE, "exact-tree", TREE, "ok"), Status.Code.OK, null},
        {"exact tree on_no_match denies",
            headers(ROUTE, "exact-tree", TREE, "nope"), Status.Code.PERMISSION_DENIED, DENIED},
        {"prefix tree longest denies",
            headers(ROUTE, "prefix-tree", TREE, "/admin/x"), Status.Code.PERMISSION_DENIED, DENIED},
        {"prefix tree shorter allows",
            headers(ROUTE, "prefix-tree", TREE, "/public"), Status.Code.OK, null},
        {"sample_percent=0 skips deny", headers(ROUTE, "sample-0"), Status.Code.OK, null},
        {"wrong-side FaultFilter on server fails UNAVAILABLE",
            headers(ROUTE, "wrong-side-fault"),
            Status.Code.UNAVAILABLE, "Filter fault-on-server is not supported on server side"},
        {"sample_percent=0 with wrong-side FaultFilter passes through OK",
            headers(ROUTE, "wrong-side-zero"), Status.Code.OK, null},
        {"sample_percent=0 with [RBAC, Fault] chain passes through OK",
            headers(ROUTE, "wrong-side-chain-zero"), Status.Code.OK, null},
        {"CEL matcher triggers RBAC deny",
            headers("x-cel", "deny"), Status.Code.PERMISSION_DENIED, DENIED},
        {"unmatched RPC fails UNAVAILABLE", new Metadata(), Status.Code.UNAVAILABLE, NO_MATCH},
    });

    assertThat(serverStreamingStatus(channel)).isEqualTo(Status.OK);
    assertThat(bidiStatus(ClientInterceptors.intercept(
        channel, MetadataUtils.newAttachHeadersInterceptor(headers(ROUTE, "skip")))))
        .isEqualTo(Status.OK);

    // Concurrent server RPCs hitting distinct branches simultaneously.
    ExecutorService pool = Executors.newFixedThreadPool(4);
    try {
      CountDownLatch go = new CountDownLatch(1);
      List<Future<Status>> futures = Arrays.asList(
          pool.submit(awaiting(go, () -> unaryStatus(channel, headers(ROUTE, "skip")))),
          pool.submit(awaiting(go, () -> unaryStatus(channel, headers(ROUTE, "deny")))),
          pool.submit(awaiting(go, () -> unaryStatus(channel, headers(ROUTE, "wrong-side-fault")))),
          pool.submit(awaiting(go, () -> unaryStatus(channel, new Metadata()))));
      go.countDown();
      assertThat(futures.get(0).get(10, TimeUnit.SECONDS)).isEqualTo(Status.OK);
      assertThat(futures.get(1).get(10, TimeUnit.SECONDS).getCode())
          .isEqualTo(Status.Code.PERMISSION_DENIED);
      assertThat(futures.get(2).get(10, TimeUnit.SECONDS).getCode())
          .isEqualTo(Status.Code.UNAVAILABLE);
      assertThat(futures.get(3).get(10, TimeUnit.SECONDS).getCode())
          .isEqualTo(Status.Code.UNAVAILABLE);
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  public void server_overridePrecedence_andNestedFiltersIgnoreOverrides() throws Exception {
    // Top-level composite has unset xds_matcher.
    // Route 1: inherits vhost override (deny).
    // Route 2: route override runs nested denyAllRbac under name "nested-rbac", while ALSO
    //          supplying an allowAll RBACPerRoute override under "nested-rbac" — the nested RBAC
    //          filter MUST ignore the per-route override and still DENY!
    // Route 3: route override skips -> OK.
    Route vhostInherited = Route.newBuilder()
        .setMatch(RouteMatch.newBuilder()
            .setPath(UNARY_PATH)
            .addHeaders(exactHeader(ROUTE, "vhost")))
        .setNonForwardingAction(NonForwardingAction.getDefaultInstance())
        .build();
    Route routeOverrideNestedIgnoresRbacPerRoute = Route.newBuilder()
        .setMatch(RouteMatch.newBuilder()
            .setPath(UNARY_PATH)
            .addHeaders(exactHeader(ROUTE, "route")))
        .setNonForwardingAction(NonForwardingAction.getDefaultInstance())
        .putTypedPerFilterConfig(COMPOSITE,
            perRouteAnyRunning(execute("nested-rbac", denyAllRbac())))
        .putTypedPerFilterConfig("nested-rbac", allowAllRbacPerRoute())
        .build();
    Route routeSkip = Route.newBuilder()
        .setMatch(RouteMatch.newBuilder()
            .setPath(UNARY_PATH)
            .addHeaders(exactHeader(ROUTE, "skip")))
        .setNonForwardingAction(NonForwardingAction.getDefaultInstance())
        .putTypedPerFilterConfig(COMPOSITE, perRouteAnyRunning(skip()))
        .build();

    VirtualHost vhost = VirtualHost.newBuilder()
        .setName("vhost")
        .addDomains("*")
        .putTypedPerFilterConfig(COMPOSITE, perRouteAnyRunning(execute("vh-deny", denyAllRbac())))
        .addRoutes(vhostInherited)
        .addRoutes(routeOverrideNestedIgnoresRbacPerRoute)
        .addRoutes(routeSkip)
        .build();

    EchoService service = new EchoService();
    Server server = startXdsServer(
        service,
        RouteConfiguration.newBuilder().setName(SERVER_RDS).addVirtualHosts(vhost).build(),
        compositeHttpFilter(/* matcher= */ null, false));
    ManagedChannel channel = directChannel(server);

    assertCases(channel, service, new Object[][] {
        {"vhost override denies", headers(ROUTE, "vhost"), Status.Code.PERMISSION_DENIED, DENIED},
        {"nested RBAC ignores RBACPerRoute override and still denies",
            headers(ROUTE, "route"), Status.Code.PERMISSION_DENIED, DENIED},
        {"route skip override beats vhost deny", headers(ROUTE, "skip"), Status.Code.OK, null},
    });
  }

  @Test
  public void server_nestedCompositeDepth8_executesAtRuntime() throws Exception {
    Matcher leafMatcher = matcherList(
        headerMatcher("x-hit", "yes", execute("leaf-rbac", denyAllRbac())),
        headerMatcher("x-hit", "no", skip()));
    Any depth8 = nestedCompositeAny(8, nested(leafMatcher));
    HttpFilter filter = HttpFilter.newBuilder().setName(COMPOSITE).setTypedConfig(depth8).build();

    EchoService service = new EchoService();
    Server server = startXdsServer(service, serverRouteConfig(serverCatchAllRoute()), filter);
    ManagedChannel channel = directChannel(server);

    assertCases(channel, service, new Object[][] {
        {"server depth=8 matched branch denies",
            headers("x-hit", "yes"), Status.Code.PERMISSION_DENIED, DENIED},
        {"server depth=8 skip branch succeeds", headers("x-hit", "no"), Status.Code.OK, null},
    });
  }

  @Test
  public void server_siblingFilterAfterComposite_andLiveRdsUpdate() throws Exception {
    HttpFilter siblingRbac = HttpFilter.newBuilder()
        .setName("sibling-rbac")
        .setTypedConfig(denyAllRbac())
        .build();
    EchoService service = new EchoService();
    Server server = startXdsServer(
        service,
        serverRouteConfig(serverCatchAllRoute()),
        compositeHttpFilter(matcherList(headerMatcher(ROUTE, "skip", skip())), false),
        siblingRbac);
    ManagedChannel channel = directChannel(server);

    // Composite skips -> sibling top-level RBAC runs and denies.
    assertThat(unaryStatus(channel, headers(ROUTE, "skip")).getCode())
        .isEqualTo(Status.Code.PERMISSION_DENIED);
    // Composite unmatched -> fails UNAVAILABLE before sibling RBAC runs.
    assertThat(unaryStatus(channel, new Metadata()).getCode()).isEqualTo(Status.Code.UNAVAILABLE);

    // Live RDS update allows sibling-rbac via RBACPerRoute and overrides composite to skip all.
    Route updated = serverCatchAllRoute().toBuilder()
        .putTypedPerFilterConfig(COMPOSITE, perRouteAnyRunning(skip()))
        .putTypedPerFilterConfig("sibling-rbac", allowAllRbacPerRoute())
        .build();
    controlPlane.setRdsConfig(SERVER_RDS, serverRouteConfig(updated));
    awaitStatus(() -> unaryStatus(channel, new Metadata()), Status.Code.OK, null);
  }

  @Test
  public void concurrentRpcs_duringLiveLdsAndRdsFilterSwaps_clientAndServer() throws Exception {
    // 1. Client side: concurrent RPCs across 4 threads while repeatedly swapping LDS and RDS
    //    between skip (OK) and faultAbort (ABORTED).
    pushClientConfig(routeConfig(catchAllRoute()),
        compositeHttpFilter(matcherList(headerMatcher(ROUTE, "go", skip())), false));
    ManagedChannel clientChannel = xdsChannel();
    assertThat(unaryStatus(clientChannel, headers(ROUTE, "go"))).isEqualTo(Status.OK);

    AtomicBoolean stopClient = new AtomicBoolean(false);
    ExecutorService pool = Executors.newFixedThreadPool(4);
    try {
      List<Future<?>> clientWorkers = new ArrayList<>();
      for (int i = 0; i < 4; i++) {
        clientWorkers.add(pool.submit(() -> {
          while (!stopClient.get()) {
            Status s = unaryStatus(clientChannel, headers(ROUTE, "go"));
            assertWithMessage("Unexpected client status during live swap: %s", s)
                .that(s.getCode()).isAnyOf(Status.Code.OK, Status.Code.ABORTED);
          }
          return null;
        }));
      }
      for (int i = 0; i < 8; i++) {
        if (i % 2 == 0) {
          Route abortRoute = catchAllRoute().toBuilder()
              .putTypedPerFilterConfig(COMPOSITE, perRouteAny(matcherList(
                  headerMatcher(ROUTE, "go", execute("f" + i, faultAbort(Status.Code.ABORTED))))))
              .build();
          controlPlane.setRdsConfig(CLIENT_RDS, routeConfig(abortRoute));
        } else {
          pushClientConfig(routeConfig(catchAllRoute()),
              compositeHttpFilter(matcherList(headerMatcher(ROUTE, "go", skip())), false));
        }
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(15));
      }
      stopClient.set(true);
      for (Future<?> f : clientWorkers) {
        f.get(10, TimeUnit.SECONDS);
      }
      awaitStatus(() -> unaryStatus(clientChannel, headers(ROUTE, "go")), Status.Code.OK, null);

      // 2. Server side: concurrent RPCs across 4 threads while swapping RDS composite overrides
      //    between skip (OK) and denyAllRbac (PERMISSION_DENIED).
      EchoService serverSvc = new EchoService();
      Server server = startXdsServer(
          serverSvc,
          serverRouteConfig(serverCatchAllRoute()),
          compositeHttpFilter(matcherList(headerMatcher(ROUTE, "go", skip())), false));
      ManagedChannel serverChannel = directChannel(server);
      assertThat(unaryStatus(serverChannel, headers(ROUTE, "go"))).isEqualTo(Status.OK);

      AtomicBoolean stopServer = new AtomicBoolean(false);
      List<Future<?>> serverWorkers = new ArrayList<>();
      for (int i = 0; i < 4; i++) {
        serverWorkers.add(pool.submit(() -> {
          while (!stopServer.get()) {
            Status s = unaryStatus(serverChannel, headers(ROUTE, "go"));
            assertWithMessage("Unexpected server status during live swap: %s", s)
                .that(s.getCode()).isAnyOf(Status.Code.OK, Status.Code.PERMISSION_DENIED);
          }
          return null;
        }));
      }
      for (int i = 0; i < 8; i++) {
        Route r = serverCatchAllRoute().toBuilder()
            .putTypedPerFilterConfig(COMPOSITE, i % 2 == 0
                ? perRouteAny(matcherList(
                    headerMatcher(ROUTE, "go", execute("r" + i, denyAllRbac()))))
                : perRouteAnyRunning(skip()))
            .build();
        controlPlane.setRdsConfig(SERVER_RDS, serverRouteConfig(r));
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(15));
      }
      stopServer.set(true);
      for (Future<?> f : serverWorkers) {
        f.get(10, TimeUnit.SECONDS);
      }
      awaitStatus(() -> unaryStatus(serverChannel, headers(ROUTE, "go")), Status.Code.OK, null);
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  public void server_flagUnset_optionalCompositeIsSkipped() throws Exception {
    assertServerFlagOffOptionalSkipped(null);
  }

  @Test
  public void server_flagFalse_optionalCompositeIsSkipped() throws Exception {
    assertServerFlagOffOptionalSkipped("false");
  }

  @Test
  public void server_flagUnset_requiredCompositeIsNotServing() throws Exception {
    assertServerFlagOffRequiredNotServing(null);
  }

  @Test
  public void server_flagFalse_requiredCompositeIsNotServing() throws Exception {
    assertServerFlagOffRequiredNotServing("false");
  }

  private void assertServerFlagOffOptionalSkipped(@Nullable String flagVal) throws Exception {
    try (PropertyScope unused = withSystemProperty(COMPOSITE_FLAG, flagVal)) {
      EchoService service = new EchoService();
      Server optionalServer = startXdsServer(
          service,
          serverRouteConfig(serverCatchAllRoute()),
          compositeHttpFilter(
              matcherList(headerMatcher(ROUTE, "x", execute("deny", denyAllRbac()))),
              /* isOptional= */ true));
      ManagedChannel channel = directChannel(optionalServer);
      assertWithMessage("flag=%s server optional", flagVal)
          .that(unaryStatus(channel, headers(ROUTE, "x"))).isEqualTo(Status.OK);
      assertThat(service.calls.get()).isEqualTo(1);
    }
  }

  private void assertServerFlagOffRequiredNotServing(@Nullable String flagVal) throws Exception {
    try (PropertyScope unused = withSystemProperty(COMPOSITE_FLAG, flagVal)) {
      SettableFuture<Void> serving = SettableFuture.create();
      SettableFuture<Throwable> notServing = SettableFuture.create();
      Server requiredServer = buildXdsServer(
          new EchoService(),
          serverListener(serverRouteConfig(serverCatchAllRoute()),
              compositeHttpFilter(matcherList(headerMatcher(ROUTE, "x", skip())), false)),
          serving, notServing);
      ExecutorService starter = Executors.newSingleThreadExecutor();
      try {
        Future<Server> start = starter.submit(requiredServer::start);
        Throwable cause = notServing.get(10, TimeUnit.SECONDS);
        assertWithMessage("flag=%s server required notServing", flagVal).that(cause).isNotNull();
        assertWithMessage("flag=%s server required cause message", flagVal)
            .that(cause.getMessage()).contains("HttpFilter [" + COMPOSITE + "]");
        assertWithMessage("flag=%s server required cause message", flagVal)
            .that(cause.getMessage()).contains("is required but unsupported for server");
        assertThat(serving.isDone()).isFalse();
        requiredServer.shutdownNow();
        assertThat(requiredServer.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        ExecutionException startFailure =
            assertThrows(ExecutionException.class, () -> start.get(5, TimeUnit.SECONDS));
        assertThat(startFailure).hasCauseThat().isInstanceOf(IOException.class);
      } finally {
        starter.shutdownNow();
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Client & server harnesses
  // -----------------------------------------------------------------------------------------------

  private void pushClientConfig(RouteConfiguration routes, HttpFilter... filters)
      throws IOException {
    if (backendServer == null) {
      backendServer = cleanup.register(
          Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
              .addService(backend)
              .build()
              .start());
      InetSocketAddress address = (InetSocketAddress) backendServer.getListenSockets().get(0);
      controlPlane.setCdsConfig(ControlPlaneRule.buildCluster());
      controlPlane.setEdsConfig(ControlPlaneRule.buildClusterLoadAssignment(
          address.getHostName(), "endpoint-host", address.getPort()));
    }
    controlPlane.setRdsConfig(CLIENT_RDS, routes);
    controlPlane.setLdsConfig(ControlPlaneRule.buildServerListener(), Listener.newBuilder()
        .setName(SERVER_HOST)
        .setApiListener(ApiListener.newBuilder()
            .setApiListener(Any.pack(hcm(CLIENT_RDS, filters))))
        .build());
  }

  private ManagedChannel xdsChannel() {
    return cleanup.register(Grpc.newChannelBuilder(
        "test-xds:///" + SERVER_HOST, InsecureChannelCredentials.create()).build());
  }

  private ManagedChannel directChannel(Server server) {
    return cleanup.register(ManagedChannelBuilder.forAddress("localhost", server.getPort())
        .usePlaintext()
        .build());
  }

  private Server startXdsServer(EchoService service, RouteConfiguration routes,
      HttpFilter... filters) throws Exception {
    SettableFuture<Void> serving = SettableFuture.create();
    Server server = buildXdsServer(service, serverListener(routes, filters), serving, null);
    ExecutorService starter = Executors.newSingleThreadExecutor();
    try {
      Future<Server> start = starter.submit(() -> {
        try {
          return server.start();
        } catch (Exception e) {
          serving.setException(e);
          throw e;
        }
      });
      serving.get(10, TimeUnit.SECONDS);
      start.get(10, TimeUnit.SECONDS);
    } finally {
      starter.shutdownNow();
    }
    return server;
  }

  private Server buildXdsServer(EchoService service, Listener listener,
      SettableFuture<Void> serving, @Nullable SettableFuture<Throwable> notServing) {
    controlPlane.setLdsConfig(listener, ControlPlaneRule.buildClientListener(SERVER_HOST));
    return cleanup.register(XdsServerBuilder.forPort(0, InsecureServerCredentials.create())
        .addService(service)
        .overrideBootstrapForTest(controlPlane.defaultBootstrapOverride())
        .xdsServingStatusListener(new XdsServerBuilder.XdsServingStatusListener() {
          @Override
          public void onServing() {
            serving.set(null);
          }

          @Override
          public void onNotServing(Throwable throwable) {
            if (notServing != null) {
              notServing.set(throwable);
            } else {
              serving.setException(throwable);
            }
          }
        })
        .build());
  }

  private Listener serverListener(RouteConfiguration routes, HttpFilter... filters) {
    controlPlane.setRdsConfig(SERVER_RDS, routes);
    io.envoyproxy.envoy.config.listener.v3.Filter hcmNetworkFilter =
        io.envoyproxy.envoy.config.listener.v3.Filter.newBuilder()
            .setName("network-filter-0")
            .setTypedConfig(Any.pack(hcm(SERVER_RDS, filters)))
            .build();
    FilterChain filterChain = FilterChain.newBuilder()
        .setName("filter-chain-0")
        .setFilterChainMatch(FilterChainMatch.newBuilder()
            .setSourceType(FilterChainMatch.ConnectionSourceType.ANY))
        .addFilters(hcmNetworkFilter)
        .build();
    return Listener.newBuilder()
        .setName(SERVER_LISTENER_NAME)
        .setTrafficDirection(TrafficDirection.INBOUND)
        .addFilterChains(filterChain)
        .setAddress(Address.newBuilder()
            .setSocketAddress(SocketAddress.newBuilder().setAddress("0.0.0.0").setPortValue(0)))
        .build();
  }

  private static HttpConnectionManager hcm(String rdsName, HttpFilter... filters) {
    HttpConnectionManager.Builder builder = HttpConnectionManager.newBuilder()
        .setRds(Rds.newBuilder()
            .setRouteConfigName(rdsName)
            .setConfigSource(ConfigSource.newBuilder()
                .setAds(AggregatedConfigSource.getDefaultInstance())));
    for (HttpFilter filter : filters) {
      builder.addHttpFilters(filter);
    }
    builder.addHttpFilters(HttpFilter.newBuilder()
        .setName("terminal-filter")
        .setTypedConfig(Any.pack(Router.getDefaultInstance())));
    return builder.build();
  }

  private static HttpFilter compositeHttpFilter(@Nullable Matcher matcher, boolean isOptional) {
    return HttpFilter.newBuilder()
        .setName(COMPOSITE)
        .setIsOptional(isOptional)
        .setTypedConfig(compositeAny(matcher))
        .build();
  }

  private static RouteConfiguration routeConfig(Route... routes) {
    VirtualHost.Builder vhost = VirtualHost.newBuilder().setName("vhost").addDomains(SERVER_HOST);
    for (Route route : routes) {
      vhost.addRoutes(route);
    }
    return RouteConfiguration.newBuilder().setName(CLIENT_RDS).addVirtualHosts(vhost).build();
  }

  private static RouteConfiguration serverRouteConfig(Route... routes) {
    VirtualHost.Builder vhost = VirtualHost.newBuilder().setName("vhost").addDomains("*");
    for (Route route : routes) {
      vhost.addRoutes(route);
    }
    return RouteConfiguration.newBuilder().setName(SERVER_RDS).addVirtualHosts(vhost).build();
  }

  private static Route catchAllRoute() {
    return pathRoute("/").build();
  }

  private static Route serverCatchAllRoute() {
    return Route.newBuilder()
        .setMatch(RouteMatch.newBuilder().setPrefix("/"))
        .setNonForwardingAction(NonForwardingAction.getDefaultInstance())
        .build();
  }

  private static io.envoyproxy.envoy.config.route.v3.HeaderMatcher exactHeader(
      String name, String value) {
    return io.envoyproxy.envoy.config.route.v3.HeaderMatcher.newBuilder()
        .setName(name)
        .setStringMatch(io.envoyproxy.envoy.type.matcher.v3.StringMatcher.newBuilder()
            .setExact(value))
        .build();
  }

  private static Route.Builder pathRoute(String pathOrPrefix) {
    RouteMatch match = pathOrPrefix.endsWith("/")
        ? RouteMatch.newBuilder().setPrefix(pathOrPrefix).build()
        : RouteMatch.newBuilder().setPath(pathOrPrefix).build();
    return Route.newBuilder()
        .setMatch(match)
        .setRoute(RouteAction.newBuilder().setCluster(CLUSTER));
  }

  private static Any neverAbort() {
    return Any.pack(HTTPFault.newBuilder()
        .setAbort(FaultAbort.newBuilder()
            .setGrpcStatus(Status.Code.INTERNAL.value())
            .setPercentage(percent(0)))
        .build());
  }

  private static Any faultDelay(long millis) {
    return Any.pack(HTTPFault.newBuilder()
        .setDelay(FaultDelay.newBuilder()
            .setFixedDelay(Durations.fromMillis(millis))
            .setPercentage(percent(100)))
        .build());
  }

  private static Any allowAllRbac() {
    return Any.pack(RBAC.newBuilder()
        .setRules(io.envoyproxy.envoy.config.rbac.v3.RBAC.newBuilder()
            .setAction(io.envoyproxy.envoy.config.rbac.v3.RBAC.Action.ALLOW)
            .putPolicies("all", Policy.newBuilder()
                .addPermissions(Permission.newBuilder().setAny(true))
                .addPrincipals(Principal.newBuilder().setAny(true))
                .build()))
        .build());
  }

  private static Any allowAllRbacPerRoute() {
    return Any.pack(RBACPerRoute.newBuilder()
        .setRbac(RBAC.newBuilder()
            .setRules(io.envoyproxy.envoy.config.rbac.v3.RBAC.newBuilder()
                .setAction(io.envoyproxy.envoy.config.rbac.v3.RBAC.Action.ALLOW)
                .putPolicies("all", Policy.newBuilder()
                    .addPermissions(Permission.newBuilder().setAny(true))
                    .addPrincipals(Principal.newBuilder().setAny(true))
                    .build())))
        .build());
  }

  private static Status bidiStatus(Channel channel) throws Exception {
    SettableFuture<Status> status = SettableFuture.create();
    StreamObserver<SimpleRequest> requests = SimpleServiceGrpc.newStub(channel)
        .withDeadlineAfter(10, TimeUnit.SECONDS)
        .bidiStreamingRpc(new StreamObserver<SimpleResponse>() {
          @Override
          public void onNext(SimpleResponse value) {}

          @Override
          public void onError(Throwable t) {
            status.set(Status.fromThrowable(t));
          }

          @Override
          public void onCompleted() {
            status.set(Status.OK);
          }
        });
    requests.onNext(SimpleRequest.getDefaultInstance());
    requests.onCompleted();
    return status.get(10, TimeUnit.SECONDS);
  }

  private static Status serverStreamingStatus(Channel channel) {
    try {
      Iterator<SimpleResponse> responses = ClientCalls.blockingServerStreamingCall(channel,
          SimpleServiceGrpc.getServerStreamingRpcMethod(),
          CallOptions.DEFAULT.withDeadlineAfter(10, TimeUnit.SECONDS),
          SimpleRequest.getDefaultInstance());
      while (responses.hasNext()) {
        responses.next();
      }
      return Status.OK;
    } catch (StatusRuntimeException e) {
      return e.getStatus();
    }
  }

  private static void assertCases(Channel channel, EchoService service, Object[][] cases) {
    for (Object[] c : cases) {
      int callsBefore = service.calls.get();
      Status actual = unaryStatus(channel, (Metadata) c[1]);
      assertWithMessage("%s: %s", c[0], actual).that(actual.getCode()).isEqualTo(c[2]);
      if (c[3] != null) {
        assertWithMessage("%s", c[0]).that(actual.getDescription()).contains((String) c[3]);
      }
      assertWithMessage("%s: backend calls", c[0]).that(service.calls.get() - callsBefore)
          .isEqualTo(c[2] == Status.Code.OK ? 1 : 0);
    }
  }

  private static Callable<Status> awaiting(CountDownLatch go, Callable<Status> rpc) {
    return () -> {
      go.await();
      return rpc.call();
    };
  }

  private static void awaitStatus(
      Supplier<Status> rpc, Status.Code expectedCode, @Nullable String expectedDescription) {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    Status last;
    do {
      last = rpc.get();
      if (last.getCode() == expectedCode
          && (expectedDescription == null
              || (last.getDescription() != null
                  && last.getDescription().contains(expectedDescription)))) {
        return;
      }
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
    } while (System.nanoTime() < deadline);
    throw new AssertionError("RPC status never became " + expectedCode + " ("
        + expectedDescription + "); last was " + last);
  }
}
