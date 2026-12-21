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
import static io.grpc.xds.CompositeFilterTestHelpers.EXT_PROC_FLAG;
import static io.grpc.xds.CompositeFilterTestHelpers.action;
import static io.grpc.xds.CompositeFilterTestHelpers.celMatcher;
import static io.grpc.xds.CompositeFilterTestHelpers.child;
import static io.grpc.xds.CompositeFilterTestHelpers.compositeAny;
import static io.grpc.xds.CompositeFilterTestHelpers.compositeAnyRunning;
import static io.grpc.xds.CompositeFilterTestHelpers.denyAllRbac;
import static io.grpc.xds.CompositeFilterTestHelpers.execute;
import static io.grpc.xds.CompositeFilterTestHelpers.executeAction;
import static io.grpc.xds.CompositeFilterTestHelpers.executeChain;
import static io.grpc.xds.CompositeFilterTestHelpers.executeSampled;
import static io.grpc.xds.CompositeFilterTestHelpers.executeSampledChain;
import static io.grpc.xds.CompositeFilterTestHelpers.executeStatefulChain;
import static io.grpc.xds.CompositeFilterTestHelpers.extProcConfig;
import static io.grpc.xds.CompositeFilterTestHelpers.faultAbort;
import static io.grpc.xds.CompositeFilterTestHelpers.headerMatcher;
import static io.grpc.xds.CompositeFilterTestHelpers.headerTree;
import static io.grpc.xds.CompositeFilterTestHelpers.headers;
import static io.grpc.xds.CompositeFilterTestHelpers.matcherFallingThroughTo;
import static io.grpc.xds.CompositeFilterTestHelpers.matcherList;
import static io.grpc.xds.CompositeFilterTestHelpers.nested;
import static io.grpc.xds.CompositeFilterTestHelpers.nestedCompositeAny;
import static io.grpc.xds.CompositeFilterTestHelpers.nestedPerRouteAny;
import static io.grpc.xds.CompositeFilterTestHelpers.parseComposite;
import static io.grpc.xds.CompositeFilterTestHelpers.parseCompositeOverride;
import static io.grpc.xds.CompositeFilterTestHelpers.parseContext;
import static io.grpc.xds.CompositeFilterTestHelpers.perRouteAny;
import static io.grpc.xds.CompositeFilterTestHelpers.perRouteAnyRunning;
import static io.grpc.xds.CompositeFilterTestHelpers.percent;
import static io.grpc.xds.CompositeFilterTestHelpers.skip;
import static io.grpc.xds.CompositeFilterTestHelpers.stubbedChannelExtProcProvider;
import static io.grpc.xds.CompositeFilterTestHelpers.unaryStatus;
import static io.grpc.xds.CompositeFilterTestHelpers.withSystemProperty;
import static org.junit.Assert.assertThrows;

import com.github.udpa.udpa.type.v1.TypedStruct;
import com.github.xds.type.matcher.v3.Matcher;
import com.github.xds.type.matcher.v3.RegexMatcher;
import com.github.xds.type.matcher.v3.StringMatcher;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.SettableFuture;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import com.google.protobuf.StringValue;
import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import io.envoyproxy.envoy.config.core.v3.RuntimeFractionalPercent;
import io.envoyproxy.envoy.config.core.v3.TypedExtensionConfig;
import io.envoyproxy.envoy.extensions.common.matching.v3.ExtensionWithMatcher;
import io.envoyproxy.envoy.extensions.common.matching.v3.ExtensionWithMatcherPerRoute;
import io.envoyproxy.envoy.extensions.filters.http.composite.v3.Composite;
import io.envoyproxy.envoy.extensions.filters.http.composite.v3.DynamicConfig;
import io.envoyproxy.envoy.extensions.filters.http.composite.v3.ExecuteFilterAction;
import io.envoyproxy.envoy.extensions.filters.http.composite.v3.FilterChainConfiguration;
import io.envoyproxy.envoy.extensions.filters.http.ext_proc.v3.ProcessingMode;
import io.envoyproxy.envoy.extensions.filters.http.fault.v3.FaultAbort;
import io.envoyproxy.envoy.extensions.filters.http.fault.v3.HTTPFault;
import io.envoyproxy.envoy.extensions.filters.http.router.v3.Router;
import io.envoyproxy.envoy.type.v3.FractionalPercent;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.MetricRecorder;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.internal.FakeClock;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.ClientResponseObserver;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import io.grpc.testing.GrpcCleanupRule;
import io.grpc.testing.protobuf.SimpleRequest;
import io.grpc.testing.protobuf.SimpleResponse;
import io.grpc.testing.protobuf.SimpleServiceGrpc;
import io.grpc.xds.CompositeFilter.CompositeFilterConfig;
import io.grpc.xds.CompositeFilter.FilterDelegate;
import io.grpc.xds.CompositeFilterTestHelpers.CompositeFlagRule;
import io.grpc.xds.CompositeFilterTestHelpers.EchoService;
import io.grpc.xds.CompositeFilterTestHelpers.PropertyScope;
import io.grpc.xds.Filter.ClientBuildContext;
import io.grpc.xds.Filter.FilterConfig;
import io.grpc.xds.Filter.FilterConfigParseContext;
import io.grpc.xds.Filter.FilterContext;
import io.grpc.xds.Filter.NamedFilterConfig;
import io.grpc.xds.Filter.ServerBuildContext;
import io.grpc.xds.VirtualHost.Route;
import io.grpc.xds.VirtualHost.Route.RouteAction;
import io.grpc.xds.VirtualHost.Route.RouteAction.ClusterWeight;
import io.grpc.xds.VirtualHost.Route.RouteMatch;
import io.grpc.xds.client.Bootstrapper;
import io.grpc.xds.client.EnvoyProtoData;
import io.grpc.xds.internal.matcher.MatchContext;
import io.grpc.xds.internal.matcher.MatchResult;
import io.grpc.xds.internal.matcher.UnifiedMatcher;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import javax.annotation.Nullable;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Unit and component tests for {@link CompositeFilter} (gRFC A103) and A103 {@link Filter} APIs.
 */
@RunWith(JUnit4.class)
public class CompositeFilterTest {
  private static final String TYPE_URL_EXT_WITH_MATCHER =
      CompositeFilter.TYPE_URL_EXTENSION_WITH_MATCHER;
  private static final String TYPE_URL_EXT_WITH_MATCHER_PER_ROUTE =
      CompositeFilter.TYPE_URL_EXTENSION_WITH_MATCHER_PER_ROUTE;
  private static final String TYPE_URL_COMPOSITE =
      "type.googleapis.com/envoy.extensions.filters.http.composite.v3.Composite";
  private static final MetricRecorder NOOP_METRICS = new MetricRecorder() {};

  @Rule public final CompositeFlagRule compositeFlag = new CompositeFlagRule();
  @Rule public final GrpcCleanupRule cleanup = new GrpcCleanupRule();

  private final FakeClock fakeClock = new FakeClock();
  private final CompositeFilter.Provider provider = new CompositeFilter.Provider();

  private static FilterRegistry defaultRegistryWithStateful() {
    return FilterRegistry.newRegistry().register(
        new CompositeFilter.Provider(),
        new FaultFilter.Provider(),
        new RbacFilter.Provider(),
        new RouterFilter.Provider(),
        new StatefulFilter.Provider());
  }

  private static Map<String, Filter> stageFilters(
      FilterRegistry registry, List<NamedFilterConfig> configs) {
    return Filter.stageFilters(
        Collections.emptyMap(),
        configs,
        registry,
        cfg -> FilterContext.create(cfg.name, NOOP_METRICS)).next;
  }

  // -----------------------------------------------------------------------------------------------
  // Provider registration, flag gating, and FilterConfigParseContext validation
  // -----------------------------------------------------------------------------------------------

  @Test
  public void providerRegistration_andDynamicFlagGating() {
    FilterRegistry defaultRegistry = FilterRegistry.getDefaultRegistry();
    Filter.Provider topProvider = defaultRegistry.get(TYPE_URL_EXT_WITH_MATCHER);
    Filter.Provider overrideProvider = defaultRegistry.get(TYPE_URL_EXT_WITH_MATCHER_PER_ROUTE);
    assertThat(topProvider).isInstanceOf(CompositeFilter.Provider.class);
    assertThat(overrideProvider).isSameInstanceAs(topProvider);
    assertThat(topProvider.typeUrls()).asList().containsExactly(
        TYPE_URL_EXT_WITH_MATCHER, TYPE_URL_EXT_WITH_MATCHER_PER_ROUTE);

    // Flag enabled via CompositeFlagRule.
    assertThat(topProvider.isClientFilter()).isTrue();
    assertThat(topProvider.isServerFilter()).isTrue();

    // Flag unset defaults to false.
    try (PropertyScope unused = withSystemProperty(COMPOSITE_FLAG, null)) {
      assertThat(topProvider.isClientFilter()).isFalse();
      assertThat(topProvider.isServerFilter()).isFalse();
    }
    // Flag explicitly false.
    try (PropertyScope unused = withSystemProperty(COMPOSITE_FLAG, "false")) {
      assertThat(topProvider.isClientFilter()).isFalse();
      assertThat(topProvider.isServerFilter()).isFalse();
    }
    // Flag restored to true.
    assertThat(topProvider.isClientFilter()).isTrue();
    assertThat(topProvider.isServerFilter()).isTrue();

    // Stateless singleton returned by newInstance.
    Filter f1 = topProvider.newInstance(FilterContext.create("c1", NOOP_METRICS));
    Filter f2 = topProvider.newInstance(FilterContext.create("c2", NOOP_METRICS));
    assertThat(f1).isSameInstanceAs(CompositeFilter.INSTANCE);
    assertThat(f2).isSameInstanceAs(CompositeFilter.INSTANCE);
  }

  @Test
  public void filterConfigParseContext_requiresFilterRegistryAndNonNegativeDepth() {
    Bootstrapper.BootstrapInfo bootstrapInfo = Bootstrapper.BootstrapInfo.builder()
        .servers(Collections.singletonList(
            Bootstrapper.ServerInfo.create("target", Collections.emptyMap())))
        .node(EnvoyProtoData.Node.newBuilder().build())
        .build();
    Bootstrapper.ServerInfo serverInfo = Bootstrapper.ServerInfo.create(
        "target", Collections.emptyMap(), false, true, false, false);

    // Omitting filterRegistry fails fast with IllegalStateException from AutoValue.
    assertThrows(IllegalStateException.class, () -> FilterConfigParseContext.builder()
        .bootstrapInfo(bootstrapInfo)
        .serverInfo(serverInfo)
        .build());

    // Passing null filterRegistry fails fast with NullPointerException.
    assertThrows(NullPointerException.class, () -> FilterConfigParseContext.builder()
        .bootstrapInfo(bootstrapInfo)
        .serverInfo(serverInfo)
        .filterRegistry(null));

    // Negative recursionDepth rejected.
    IllegalArgumentException neg = assertThrows(IllegalArgumentException.class,
        () -> FilterConfigParseContext.builder()
            .bootstrapInfo(bootstrapInfo)
            .serverInfo(serverInfo)
            .filterRegistry(FilterRegistry.getDefaultRegistry())
            .recursionDepth(-1)
            .build());
    assertThat(neg).hasMessageThat().contains("recursionDepth");
  }

  // -----------------------------------------------------------------------------------------------
  // Filter.collectAllFilterConfigs (#4, #7, #11)
  // -----------------------------------------------------------------------------------------------

  @Test
  public void collectAllFilterConfigs_distinctOverrideClass_foreignIgnored_andSameKeyExpansion() {
    FilterRegistry defaultReg = FilterRegistry.getDefaultRegistry();

    // #4: Real ExtAuthzFilter distinct override class matches; foreign composite override ignored.
    ExtAuthzFilter.ExtAuthzFilterConfig extAuthzTop =
        new ExtAuthzFilter.ExtAuthzFilterConfig(null);
    ExtAuthzFilter.ExtAuthzFilterConfigOverride extAuthzOverride =
        new ExtAuthzFilter.ExtAuthzFilterConfigOverride();
    CompositeFilterConfig foreignCompositeOverride = parseCompositeOverride(
        defaultReg,
        perRouteAnyRunning(execute("should-not-collect", faultAbort(Status.Code.ABORTED))));
    assertThat(Filter.isCompatibleOverride(extAuthzTop, extAuthzOverride, defaultReg)).isTrue();
    assertThat(Filter.isCompatibleOverride(extAuthzTop, foreignCompositeOverride, defaultReg))
        .isFalse();

    VirtualHost extAuthzVhost = VirtualHost.create(
        "vh-extauthz",
        ImmutableList.of("example.com"),
        ImmutableList.of(Route.forAction(
            RouteMatch.withPathExactOnly("/svc/m"),
            RouteAction.forCluster("c1", ImmutableList.of(), null, null, false),
            ImmutableMap.of("authz", foreignCompositeOverride))),
        ImmutableMap.of("authz", extAuthzOverride));
    List<NamedFilterConfig> extAuthzCollected = Filter.collectAllFilterConfigs(
        ImmutableList.of(new NamedFilterConfig("authz", extAuthzTop)),
        ImmutableList.of(extAuthzVhost),
        /* isServer= */ false,
        defaultReg);
    assertThat(stateKeys(extAuthzCollected)).containsExactly("authz_" + extAuthzTop.typeUrl());

    // #4: Custom multi-type provider whose distinct override class exposes nested configs, plus
    // weighted-cluster inclusion on client (excluded on server) and non-forwarding route safety.
    String primaryType = "type.googleapis.com/grpc.test.MultiParent";
    String overrideType = "type.googleapis.com/grpc.test.MultiParentOverride";
    String foreignType = "type.googleapis.com/grpc.test.ForeignParent";
    StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();
    NamedFilterConfig nestedFromVhostOv =
        new NamedFilterConfig("vh-child", new StatefulFilter.Config("vh"));
    NamedFilterConfig nestedFromRouteOv =
        new NamedFilterConfig("rt-child", new StatefulFilter.Config("rt"));
    NamedFilterConfig nestedFromWeightOv =
        new NamedFilterConfig("wt-child", new StatefulFilter.Config("wt"));
    NamedFilterConfig nestedFromForeignOv =
        new NamedFilterConfig("foreign-child", new StatefulFilter.Config("foreign"));
    Filter.Provider multiProvider =
        new MultiTypeStubProvider(primaryType, overrideType);
    Filter.Provider foreignProvider = new MultiTypeStubProvider(foreignType);
    FilterRegistry customReg = FilterRegistry.newRegistry().register(
        multiProvider, foreignProvider, statefulProvider, provider,
        new FaultFilter.Provider(), new RbacFilter.Provider());

    FilterConfig topParent = new NestedStubConfig(primaryType, ImmutableList.of());
    FilterConfig vhostOv = new DistinctNestedOverrideConfig(
        overrideType, ImmutableList.of(nestedFromVhostOv));
    FilterConfig routeOv = new DistinctNestedOverrideConfig(
        overrideType, ImmutableList.of(nestedFromRouteOv));
    FilterConfig weightOv = new DistinctNestedOverrideConfig(
        overrideType, ImmutableList.of(nestedFromWeightOv));
    FilterConfig foreignOv = new NestedStubConfig(
        foreignType, ImmutableList.of(nestedFromForeignOv));

    Route weightedRoute = Route.forAction(
        RouteMatch.withPathExactOnly("/svc/weighted"),
        RouteAction.forWeightedClusters(
            ImmutableList.of(ClusterWeight.create("c1", 100, ImmutableMap.of("p", weightOv))),
            ImmutableList.of(), null, null, false),
        ImmutableMap.of("p", routeOv));
    Route nonForwardingRoute = Route.forNonForwardingAction(
        RouteMatch.withPathExactOnly("/svc/nonfwd"),
        ImmutableMap.of("p", foreignOv));
    VirtualHost vh = VirtualHost.create(
        "vh",
        ImmutableList.of("example.com"),
        ImmutableList.of(weightedRoute, nonForwardingRoute),
        ImmutableMap.of("p", vhostOv));

    List<NamedFilterConfig> clientCollected = Filter.collectAllFilterConfigs(
        ImmutableList.of(new NamedFilterConfig("p", topParent)),
        ImmutableList.of(vh),
        /* isServer= */ false,
        customReg);
    assertThat(stateKeys(clientCollected)).containsExactly(
        "p_" + primaryType,
        nestedFromVhostOv.filterStateKey(),
        nestedFromRouteOv.filterStateKey(),
        nestedFromWeightOv.filterStateKey());

    // On server side, weighted-cluster overrides are skipped.
    List<NamedFilterConfig> serverCollected = Filter.collectAllFilterConfigs(
        ImmutableList.of(new NamedFilterConfig("p", topParent)),
        ImmutableList.of(vh),
        /* isServer= */ true,
        customReg);
    assertThat(stateKeys(serverCollected)).containsExactly(
        "p_" + primaryType,
        nestedFromVhostOv.filterStateKey(),
        nestedFromRouteOv.filterStateKey());

    // #11: Distinct nested CompositeFilterConfigs sharing the same filterStateKey() ("inner")
    // across two branches AND across LDS vs RDS override must expand ALL transitive children.
    Any innerBranchA = compositeAnyRunning(executeStatefulChain("child_a"));
    Any innerBranchB = compositeAnyRunning(executeStatefulChain("child_b"));
    Any innerOverrideC = compositeAnyRunning(executeStatefulChain("child_c"));
    CompositeFilterConfig topComposite = parseComposite(customReg, compositeAny(matcherList(
        headerMatcher("x-b", "a", execute("inner", innerBranchA)),
        headerMatcher("x-b", "b", execute("inner", innerBranchB)))));
    CompositeFilterConfig overrideComposite = parseCompositeOverride(
        customReg, perRouteAnyRunning(execute("inner", innerOverrideC)));
    VirtualHost compVhost = VirtualHost.create(
        "vh-comp",
        ImmutableList.of("example.com"),
        ImmutableList.of(),
        ImmutableMap.of("comp", overrideComposite));

    List<NamedFilterConfig> expanded = Filter.collectAllFilterConfigs(
        ImmutableList.of(new NamedFilterConfig("comp", topComposite)),
        ImmutableList.of(compVhost),
        /* isServer= */ false,
        customReg);
    // "inner" appears once (deduplicated by filterStateKey), yet all 3 children are collected!
    assertThat(stateKeys(expanded)).containsExactly(
        "comp_" + TYPE_URL_EXT_WITH_MATCHER,
        "inner_" + TYPE_URL_EXT_WITH_MATCHER,
        "child_a_" + StatefulFilter.DEFAULT_TYPE_URL,
        "child_b_" + StatefulFilter.DEFAULT_TYPE_URL,
        "child_c_" + StatefulFilter.DEFAULT_TYPE_URL);

    // Null hcmConfigs returns empty list.
    assertThat(Filter.collectAllFilterConfigs(null, ImmutableList.of(compVhost), false, customReg))
        .isEmpty();
  }

  // -----------------------------------------------------------------------------------------------
  // Config parsing: accepted cases & side-filtered directNestedFilterConfigs
  // -----------------------------------------------------------------------------------------------

  @Test
  public void parseAccepted_exactDirectNestedFilterKeys() {
    FilterRegistry reg = defaultRegistryWithStateful();
    Any fault = faultAbort(Status.Code.INTERNAL);
    Any rbac = denyAllRbac();
    Any stateful = Any.newBuilder().setTypeUrl(StatefulFilter.DEFAULT_TYPE_URL).build();

    // Unset xds_matcher -> passthrough (deprecated matcher field ignored).
    @SuppressWarnings("deprecation")
    ExtensionWithMatcher unsetXdsMatcherWithDeprecated = ExtensionWithMatcher.newBuilder()
        .setExtensionConfig(child("composite", Any.pack(Composite.getDefaultInstance())))
        .setMatcher(io.envoyproxy.envoy.config.common.matcher.v3.Matcher.getDefaultInstance())
        .build();
    CompositeFilterConfig passthrough =
        parseComposite(reg, Any.pack(unsetXdsMatcherWithDeprecated));
    assertThat(passthrough.matcher).isNull();
    assertThat(passthrough.directNestedFilterConfigs(false)).isEmpty();
    assertThat(passthrough.directNestedFilterConfigs(true)).isEmpty();
    assertThat(CompositeFilter.INSTANCE.buildClientInterceptor(
        passthrough, null, ClientBuildContext.forTesting(fakeClock.getScheduledExecutorService())))
        .isNull();
    assertThat(CompositeFilter.INSTANCE.buildServerInterceptor(
        passthrough, null, ServerBuildContext.empty()))
        .isNull();

    // URL-only Composite Any (non-empty value bytes ignored) and UDPA/xDS TypedStruct unwrapping.
    Any urlOnlyComposite = Any.newBuilder()
        .setTypeUrl(TYPE_URL_COMPOSITE)
        .setValue(ByteString.copyFromUtf8("ignored-unknown-bytes"))
        .build();
    Any udpaComposite = Any.pack(TypedStruct.newBuilder().setTypeUrl(TYPE_URL_COMPOSITE).build());
    Any xdsComposite = Any.pack(
        com.github.xds.type.v3.TypedStruct.newBuilder().setTypeUrl(TYPE_URL_COMPOSITE).build());
    for (Any extCfgAny : Arrays.asList(urlOnlyComposite, udpaComposite, xdsComposite)) {
      Any env = Any.pack(ExtensionWithMatcher.newBuilder()
          .setExtensionConfig(child("c", extCfgAny))
          .setXdsMatcher(matcherFallingThroughTo(skip()))
          .build());
      CompositeFilterConfig parsed = parseComposite(reg, env);
      assertThat(parsed.matcher).isNotNull();
      assertThat(parsed.directNestedFilterConfigs(false)).isEmpty();
    }

    // Table-driven accepted cases:
    // {label, rawAny, isOverride, expectedClientKeys, expectedServerKeys}.
    Any udpaChild = Any.pack(TypedStruct.newBuilder()
        .setTypeUrl(StatefulFilter.DEFAULT_TYPE_URL)
        .setValue(Struct.newBuilder()
            .putFields("k", Value.newBuilder().setStringValue("v").build()))
        .build());
    Any xdsChild = Any.pack(com.github.xds.type.v3.TypedStruct.newBuilder()
        .setTypeUrl(StatefulFilter.DEFAULT_TYPE_URL)
        .build());

    // filter_chain overrides typed_config; dynamic_config and filter_chain_name are ignored.
    ExecuteFilterAction chainOverridesTyped = ExecuteFilterAction.newBuilder()
        .setTypedConfig(child("ignored-fault", fault))
        .setFilterChain(FilterChainConfiguration.newBuilder()
            .addTypedConfig(child("in-chain", stateful)))
        .setDynamicConfig(DynamicConfig.newBuilder().setName("ignored-dynamic"))
        .setFilterChainName("ignored-name")
        .setSamplePercent(RuntimeFractionalPercent.newBuilder()
            .setRuntimeKey("ignored.runtime.key")
            .setDefaultValue(FractionalPercent.newBuilder()
                .setNumerator(50)
                .setDenominator(FractionalPercent.DenominatorType.TEN_THOUSAND)))
        .build();

    // Empty filter_chain is a valid passthrough.
    ExecuteFilterAction emptyChain = ExecuteFilterAction.newBuilder()
        .setFilterChain(FilterChainConfiguration.getDefaultInstance())
        .build();

    // Mixed client-only (fault), server-only (rbac), and [supported, wrong-side] chains.
    Matcher mixedMatcher = matcherList(
        execute("only-rbac", rbac),
        headerMatcher("x-a", "1", execute("only-fault", fault)),
        headerMatcher("x-b", "2", executeChain(
            child("sf-client-drop", stateful), child("rbac-drop", rbac))),
        headerMatcher("x-c", "3", executeChain(
            child("sf-server-drop", stateful), child("fault-drop", fault))),
        headerMatcher("x-d", "4", execute("both-sf", stateful)),
        headerMatcher("x-e", "5", skip()));

    Object[][] cases = new Object[][] {
        {
            "chain overrides typed_config & ignores dynamic_config/runtime_key",
            compositeAnyRunning(executeAction(chainOverridesTyped)),
            false,
            ImmutableList.of("in-chain_" + StatefulFilter.DEFAULT_TYPE_URL),
            ImmutableList.of("in-chain_" + StatefulFilter.DEFAULT_TYPE_URL),
        },
        {
            "empty filter_chain passthrough",
            compositeAnyRunning(executeAction(emptyChain)),
            false,
            ImmutableList.of(),
            ImmutableList.of(),
        },
        {
            "UDPA and xDS TypedStruct child unwrapping",
            compositeAnyRunning(executeChain(child("u", udpaChild), child("x", xdsChild))),
            false,
            ImmutableList.of(
                "u_" + StatefulFilter.DEFAULT_TYPE_URL,
                "x_" + StatefulFilter.DEFAULT_TYPE_URL),
            ImmutableList.of(
                "u_" + StatefulFilter.DEFAULT_TYPE_URL,
                "x_" + StatefulFilter.DEFAULT_TYPE_URL),
        },
        {
            "side filtering omits wrong-side singletons and mixed chains",
            compositeAny(mixedMatcher),
            false,
            ImmutableList.of(
                "only-fault_" + FaultFilter.TYPE_URL,
                "sf-server-drop_" + StatefulFilter.DEFAULT_TYPE_URL,
                "fault-drop_" + FaultFilter.TYPE_URL,
                "both-sf_" + StatefulFilter.DEFAULT_TYPE_URL),
            ImmutableList.of(
                "sf-client-drop_" + StatefulFilter.DEFAULT_TYPE_URL,
                "rbac-drop_" + RbacFilter.TYPE_URL,
                "both-sf_" + StatefulFilter.DEFAULT_TYPE_URL,
                "only-rbac_" + RbacFilter.TYPE_URL),
        },
        {
            "per-route override with matcher_tree exact + on_no_match",
            perRouteAny(headerTree("x-k", false,
                ImmutableMap.of("v", execute("fault-ov", fault)),
                execute("rbac-ov", rbac))),
            true,
            ImmutableList.of("fault-ov_" + FaultFilter.TYPE_URL),
            ImmutableList.of("rbac-ov_" + RbacFilter.TYPE_URL),
        },
    };

    for (Object[] tc : cases) {
      String label = (String) tc[0];
      Any raw = (Any) tc[1];
      boolean isOverride = (Boolean) tc[2];
      @SuppressWarnings("unchecked")
      List<String> expectedClient = (List<String>) tc[3];
      @SuppressWarnings("unchecked")
      List<String> expectedServer = (List<String>) tc[4];

      CompositeFilterConfig parsed = isOverride
          ? parseCompositeOverride(reg, raw) : parseComposite(reg, raw);
      assertWithMessage("%s (client keys)", label)
          .that(stateKeys(parsed.directNestedFilterConfigs(false)))
          .containsExactlyElementsIn(expectedClient);
      assertWithMessage("%s (server keys)", label)
          .that(stateKeys(parsed.directNestedFilterConfigs(true)))
          .containsExactlyElementsIn(expectedServer);
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Config parsing: rejected error messages (table-driven)
  // -----------------------------------------------------------------------------------------------

  @Test
  public void parseRejected_errorMessages() {
    FilterRegistry reg = defaultRegistryWithStateful();
    FilterConfigParseContext ctx = parseContext(reg);
    ByteString corruptBytes = ByteString.copyFrom(new byte[] {(byte) 0x80});

    // Disabled provider (neither client nor server).
    String disabledType = "type.googleapis.com/grpc.test.DisabledChild";
    FilterRegistry regWithDisabled = FilterRegistry.newRegistry().register(
        new CompositeFilter.Provider(),
        new FaultFilter.Provider(),
        new RouterFilter.Provider(),
        new DisabledStubProvider(disabledType));
    FilterConfigParseContext ctxWithDisabled = parseContext(regWithDisabled);

    // keep_matching=true in 4 positions: list rule, nested matcher, matcher_tree, on_no_match.
    Matcher keepMatchingList = matcherList(Matcher.MatcherList.FieldMatcher.newBuilder()
        .setPredicate(headerMatcher("x-h", "v", skip()).getPredicate())
        .setOnMatch(skip().toBuilder().setKeepMatching(true))
        .build());
    Matcher keepMatchingNested = matcherList(headerMatcher("x-h", "v",
        Matcher.OnMatch.newBuilder()
            .setMatcher(matcherFallingThroughTo(skip()))
            .setKeepMatching(true)
            .build()));
    Matcher keepMatchingTree = headerTree("x-h", false,
        ImmutableMap.of("v", skip().toBuilder().setKeepMatching(true).build()), null);
    Matcher keepMatchingOnNoMatch = matcherList(
        skip().toBuilder().setKeepMatching(true).build(),
        headerMatcher("x-h", "v", skip()));

    Any corruptSkip = Any.newBuilder()
        .setTypeUrl("type.googleapis.com/envoy.extensions.filters.common.matcher.action.v3."
            + "SkipFilter")
        .setValue(corruptBytes)
        .build();
    Any typedStructSkip = Any.pack(TypedStruct.newBuilder()
        .setTypeUrl("type.googleapis.com/envoy.extensions.filters.common.matcher.action.v3."
            + "SkipFilter")
        .build());
    Any typedStructExecute = Any.pack(TypedStruct.newBuilder()
        .setTypeUrl("type.googleapis.com/envoy.extensions.filters.http.composite.v3."
            + "ExecuteFilterAction")
        .build());
    Any corruptExecute = Any.newBuilder()
        .setTypeUrl("type.googleapis.com/envoy.extensions.filters.http.composite.v3."
            + "ExecuteFilterAction")
        .setValue(corruptBytes)
        .build();
    Any corruptTypedStruct = Any.newBuilder()
        .setTypeUrl("type.googleapis.com/xds.type.v3.TypedStruct")
        .setValue(corruptBytes)
        .build();
    Any badFault = Any.pack(HTTPFault.newBuilder()
        .setAbort(FaultAbort.getDefaultInstance()).build());
    Any routerAny = Any.pack(Router.getDefaultInstance());
    Matcher invalidSafeRegexMatcher = matcherList(
        Matcher.MatcherList.FieldMatcher.newBuilder()
            .setPredicate(Matcher.MatcherList.Predicate.newBuilder()
                .setSinglePredicate(Matcher.MatcherList.Predicate.SinglePredicate.newBuilder()
                    .setInput(headerMatcher("x-re", "v", skip())
                        .getPredicate().getSinglePredicate().getInput())
                    .setValueMatch(StringMatcher.newBuilder()
                        .setSafeRegex(RegexMatcher.newBuilder()
                            .setGoogleRe2(RegexMatcher.GoogleRE2.getDefaultInstance())
                            .setRegex("[unclosed")))))
            .setOnMatch(skip())
            .build());

    // {label, rawMessage, isOverride, context, expectedErrorSubstring}
    Object[][] cases = new Object[][] {
        {"non-Any top-level (outer TypedStruct Struct)",
            Struct.getDefaultInstance(), false, ctx, "Invalid message type:"},
        {"non-Any override (outer TypedStruct Struct)",
            Struct.getDefaultInstance(), true, ctx, "Invalid message type:"},
        {"wrong Any type top-level",
            Any.pack(StringValue.of("bad")), false, ctx, "Expected ExtensionWithMatcher"},
        {"wrong Any type override",
            Any.pack(StringValue.of("bad")), true, ctx, "Expected ExtensionWithMatcherPerRoute"},
        {"swapped ExtensionWithMatcherPerRoute passed to parseFilterConfig",
            perRouteAnyRunning(skip()), false, ctx, "Expected ExtensionWithMatcher"},
        {"swapped ExtensionWithMatcher passed to parseFilterConfigOverride",
            compositeAnyRunning(skip()), true, ctx, "Expected ExtensionWithMatcherPerRoute"},
        {"invalid safe_regex PatternSyntaxException converted to ConfigOrError",
            compositeAny(invalidSafeRegexMatcher), false, ctx, "Failed to create matcher:"},
        {"corrupt ExtensionWithMatcher bytes",
            Any.newBuilder().setTypeUrl(TYPE_URL_EXT_WITH_MATCHER).setValue(corruptBytes).build(),
            false, ctx, "Invalid proto:"},
        {"corrupt ExtensionWithMatcherPerRoute bytes",
            Any.newBuilder().setTypeUrl(TYPE_URL_EXT_WITH_MATCHER_PER_ROUTE)
                .setValue(corruptBytes).build(),
            true, ctx, "Invalid proto:"},
        {"missing extension_config",
            Any.pack(ExtensionWithMatcher.getDefaultInstance()), false, ctx,
            "extension_config must contain an empty Composite proto"},
        {"missing extension_config.typed_config",
            Any.pack(ExtensionWithMatcher.newBuilder()
                .setExtensionConfig(TypedExtensionConfig.newBuilder().setName("c")).build()),
            false, ctx, "extension_config must contain an empty Composite proto"},
        {"wrong extension_config type URL",
            Any.pack(ExtensionWithMatcher.newBuilder()
                .setExtensionConfig(child("c", Any.pack(StringValue.of("not-composite")))).build()),
            false, ctx, "extension_config must contain an empty Composite proto"},
        {"corrupt TypedStruct in extension_config",
            Any.pack(ExtensionWithMatcher.newBuilder()
                .setExtensionConfig(child("c", corruptTypedStruct)).build()),
            false, ctx, "Invalid ExtensionWithMatcher.extension_config proto:"},
        {"unset ExtensionWithMatcherPerRoute.xds_matcher",
            Any.pack(ExtensionWithMatcherPerRoute.getDefaultInstance()), true, ctx,
            "ExtensionWithMatcherPerRoute.xds_matcher must be set"},
        {"empty Matcher (no matcher_list or matcher_tree)",
            compositeAny(Matcher.getDefaultInstance()), false, ctx,
            "no matcher_list or matcher_tree"},
        {"keep_matching=true in matcher_list",
            compositeAny(keepMatchingList), false, ctx, "keep_matching"},
        {"keep_matching=true on nested matcher",
            compositeAny(keepMatchingNested), false, ctx, "keep_matching"},
        {"keep_matching=true in matcher_tree",
            compositeAny(keepMatchingTree), false, ctx, "keep_matching"},
        {"keep_matching=true in on_no_match",
            compositeAny(keepMatchingOnNoMatch), false, ctx, "keep_matching"},
        {"corrupt SkipFilter bytes",
            compositeAnyRunning(action("skip", corruptSkip)), false, ctx,
            "Could not parse SkipFilter action"},
        {"SkipFilter wrapped in TypedStruct",
            compositeAnyRunning(action("skip", typedStructSkip)), false, ctx,
            "Expected ExecuteFilterAction or SkipFilter"},
        {"ExecuteFilterAction wrapped in TypedStruct",
            compositeAnyRunning(action("exec", typedStructExecute)), false, ctx,
            "Expected ExecuteFilterAction or SkipFilter"},
        {"unknown action type URL",
            compositeAnyRunning(action("bad", Any.pack(StringValue.of("x")))), false, ctx,
            "Expected ExecuteFilterAction or SkipFilter"},
        {"corrupt ExecuteFilterAction bytes",
            compositeAnyRunning(action("exec", corruptExecute)), false, ctx,
            "Could not parse ExecuteFilterAction"},
        {"ExecuteFilterAction with neither typed_config nor filter_chain",
            compositeAnyRunning(executeAction(ExecuteFilterAction.getDefaultInstance())),
            false, ctx, "must specify either typed_config or filter_chain"},
        {"ExecuteFilterAction with only dynamic_config",
            compositeAnyRunning(executeAction(ExecuteFilterAction.newBuilder()
                .setDynamicConfig(DynamicConfig.newBuilder().setName("dyn-only"))
                .build())),
            false, ctx, "must specify either typed_config or filter_chain"},
        {"child filter missing typed_config",
            compositeAnyRunning(executeAction(ExecuteFilterAction.newBuilder()
                .setTypedConfig(TypedExtensionConfig.newBuilder().setName("empty-child"))
                .build())),
            false, ctx, "Nested filter [empty-child] has no typed_config"},
        {"child filter corrupt TypedStruct",
            compositeAnyRunning(execute("bad-ts", corruptTypedStruct)), false, ctx,
            "Failed to unpack TypedStruct"},
        {"unregistered child filter",
            compositeAnyRunning(execute("unknown", Any.pack(StringValue.of("u")))), false, ctx,
            "Action filter not found:"},
        {"disabled child filter (neither client nor server)",
            compositeAnyRunning(execute("dis", Any.newBuilder().setTypeUrl(disabledType).build())),
            false, ctxWithDisabled, "Action filter not found: " + disabledType},
        {"invalid child filter config",
            compositeAnyRunning(execute("bad-fault", badFault)), false, ctx,
            "Failed to parse child filter [bad-fault]:"},
        {"terminal RouterFilter at depth 1",
            compositeAnyRunning(execute("router", routerAny)), false, ctx,
            "Nested filter cannot be a terminal filter"},
        {"terminal RouterFilter at depth 2",
            compositeAnyRunning(execute("inner", compositeAnyRunning(execute("r", routerAny)))),
            false, ctx, "Nested filter cannot be a terminal filter"},
        {"sample_percent missing default_value",
            compositeAnyRunning(executeAction(ExecuteFilterAction.newBuilder()
                .setTypedConfig(child("f", faultAbort(Status.Code.INTERNAL)))
                .setSamplePercent(RuntimeFractionalPercent.newBuilder().setRuntimeKey("k"))
                .build())),
            false, ctx, "sample_percent.default_value: field not set"},
        {"sample_percent UNRECOGNIZED denominator",
            compositeAnyRunning(executeAction(ExecuteFilterAction.newBuilder()
                .setTypedConfig(child("f", faultAbort(Status.Code.INTERNAL)))
                .setSamplePercent(RuntimeFractionalPercent.newBuilder()
                    .setDefaultValue(FractionalPercent.newBuilder()
                        .setNumerator(50).setDenominatorValue(999)))
                .build())),
            false, ctx, "Unknown denominator type:"},
    };

    for (Object[] tc : cases) {
      String label = (String) tc[0];
      Message raw = (Message) tc[1];
      boolean isOverride = (Boolean) tc[2];
      FilterConfigParseContext parseCtx = (FilterConfigParseContext) tc[3];
      String expectedErr = (String) tc[4];

      ConfigOrError<CompositeFilterConfig> result = isOverride
          ? provider.parseFilterConfigOverride(raw, parseCtx)
          : provider.parseFilterConfig(raw, parseCtx);
      assertWithMessage("%s: expected error", label).that(result.config).isNull();
      assertWithMessage("%s", label).that(result.errorDetail).contains(expectedErr);
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Recursion & matcher depth boundaries (#10)
  // -----------------------------------------------------------------------------------------------

  @Test
  public void recursionDepthLimits_compositeDepth8Accepted_depth9Rejected_andMatcherDepth16() {
    FilterRegistry reg = defaultRegistryWithStateful();
    FilterConfigParseContext ctx = parseContext(reg);
    Matcher.OnMatch leaf = execute("leaf-fault", faultAbort(Status.Code.RESOURCE_EXHAUSTED));

    // Composite depth 8 (8 composites at depths 0..7 around leaf) passes top-level & override.
    ConfigOrError<CompositeFilterConfig> topDepth8 =
        provider.parseFilterConfig(nestedCompositeAny(8, leaf), ctx);
    assertWithMessage("top depth 8").that(topDepth8.errorDetail).isNull();
    assertThat(topDepth8.config).isNotNull();

    ConfigOrError<CompositeFilterConfig> ovDepth8 =
        provider.parseFilterConfigOverride(nestedPerRouteAny(8, leaf), ctx);
    assertWithMessage("override depth 8").that(ovDepth8.errorDetail).isNull();
    assertThat(ovDepth8.config).isNotNull();

    // Composite depth 9 fails on both top-level and override.
    ConfigOrError<CompositeFilterConfig> topDepth9 =
        provider.parseFilterConfig(nestedCompositeAny(9, leaf), ctx);
    assertThat(topDepth9.errorDetail).contains("Maximum recursion depth of 8 exceeded");

    ConfigOrError<CompositeFilterConfig> ovDepth9 =
        provider.parseFilterConfigOverride(nestedPerRouteAny(9, leaf), ctx);
    assertThat(ovDepth9.errorDetail).contains("Maximum recursion depth of 8 exceeded");

    // UnifiedMatcher depth inside composite: 16 Matcher nodes (15 wraps) passes; 17 fails.
    Matcher m16 = matcherFallingThroughTo(skip());
    for (int i = 0; i < 15; i++) {
      m16 = matcherFallingThroughTo(nested(m16));
    }
    assertThat(provider.parseFilterConfig(compositeAny(m16), ctx).errorDetail).isNull();

    Matcher m17 = matcherFallingThroughTo(nested(m16));
    assertThat(provider.parseFilterConfig(compositeAny(m17), ctx).errorDetail)
        .contains("Matcher tree depth exceeds limit of 16");
  }

  // -----------------------------------------------------------------------------------------------
  // CompositeFilterConfig value semantics & invariant
  // -----------------------------------------------------------------------------------------------

  @Test
  public void compositeFilterConfig_equalityHashCodeAndInvariant() {
    FilterRegistry reg = defaultRegistryWithStateful();
    CompositeFilterConfig nullA = parseComposite(reg, compositeAny(null));
    CompositeFilterConfig nullB = parseComposite(reg, compositeAny(null));
    CompositeFilterConfig skipA = parseComposite(reg, compositeAnyRunning(skip()));
    CompositeFilterConfig skipB = parseComposite(reg, compositeAnyRunning(skip()));
    CompositeFilterConfig faultCfg =
        parseComposite(reg, compositeAnyRunning(execute("f", faultAbort(Status.Code.INTERNAL))));

    assertThat(nullA).isEqualTo(nullB);
    assertThat(nullA.hashCode()).isEqualTo(nullB.hashCode());
    assertThat(skipA).isEqualTo(skipB);
    assertThat(skipA.hashCode()).isEqualTo(skipB.hashCode());
    assertThat(nullA).isNotEqualTo(skipA);
    assertThat(skipA).isNotEqualTo(faultCfg);
    assertThat(nullA.toString()).contains("matcher=none");
    assertThat(skipA.toString()).contains("matcher=set");

    // Invariant: matcher and matcherProto must both be null or both non-null.
    assertThrows(IllegalArgumentException.class,
        () -> new CompositeFilterConfig(null, matcherFallingThroughTo(skip())));
    assertThrows(IllegalArgumentException.class,
        () -> new CompositeFilterConfig(skipA.matcher, null));
  }

  // -----------------------------------------------------------------------------------------------
  // Sampling & unsigned numerator overflow safety (#10)
  // -----------------------------------------------------------------------------------------------

  @Test
  public void samplePercent_rateCalculationAndUnsignedHighNumeratorCappedAt100Percent() {
    AtomicInteger randomRoll = new AtomicInteger();
    AtomicInteger randomCalls = new AtomicInteger();
    ThreadSafeRandom fakeRandom = new ThreadSafeRandom() {
      @Override
      public int nextInt(int bound) {
        assertThat(bound).isEqualTo(1_000_000);
        randomCalls.incrementAndGet();
        return randomRoll.get();
      }

      @Override
      public long nextLong() {
        throw new AssertionError("unexpected");
      }

      @Override
      public long nextLong(long bound) {
        throw new AssertionError("unexpected");
      }
    };

    // Null samplePercent -> 100% (never invokes random).
    FilterDelegate always = new FilterDelegate(
        ImmutableList.of(), null, null, null, fakeRandom);
    assertThat(always.shouldExecute()).isTrue();
    assertThat(randomCalls.get()).isEqualTo(0);

    // 0% -> never executes (never invokes random).
    FilterDelegate zero = new FilterDelegate(
        ImmutableList.of(), null, null, percent(0), fakeRandom);
    assertThat(zero.shouldExecute()).isFalse();
    assertThat(randomCalls.get()).isEqualTo(0);

    // 25% (HUNDRED) -> threshold 250_000.
    FilterDelegate quarter = new FilterDelegate(
        ImmutableList.of(), null, null, percent(25), fakeRandom);
    randomRoll.set(249_999);
    assertThat(quarter.shouldExecute()).isTrue();
    randomRoll.set(250_000);
    assertThat(quarter.shouldExecute()).isFalse();

    // TEN_THOUSAND (123 / 10_000 = 12_300 / 1_000_000).
    FilterDelegate tenK = new FilterDelegate(
        ImmutableList.of(), null, null,
        FractionalPercent.newBuilder()
            .setNumerator(123)
            .setDenominator(FractionalPercent.DenominatorType.TEN_THOUSAND)
            .build(),
        fakeRandom);
    randomRoll.set(12_299);
    assertThat(tenK.shouldExecute()).isTrue();
    randomRoll.set(12_300);
    assertThat(tenK.shouldExecute()).isFalse();

    // MILLION (7 / 1_000_000).
    FilterDelegate million = new FilterDelegate(
        ImmutableList.of(), null, null,
        FractionalPercent.newBuilder()
            .setNumerator(7)
            .setDenominator(FractionalPercent.DenominatorType.MILLION)
            .build(),
        fakeRandom);
    randomRoll.set(6);
    assertThat(million.shouldExecute()).isTrue();
    randomRoll.set(7);
    assertThat(million.shouldExecute()).isFalse();

    // Unsigned high numerators (0x80000000 = Integer.MIN_VALUE and -1 = 0xFFFFFFFF) cap at 100%
    // cleanly without signed overflow!
    int callsBefore = randomCalls.get();
    for (int unsignedHigh : Arrays.asList(Integer.MIN_VALUE, -1, 1_000_001)) {
      for (FractionalPercent.DenominatorType denom : Arrays.asList(
          FractionalPercent.DenominatorType.HUNDRED,
          FractionalPercent.DenominatorType.TEN_THOUSAND,
          FractionalPercent.DenominatorType.MILLION)) {
        FilterDelegate capped = new FilterDelegate(
            ImmutableList.of(), null, null,
            FractionalPercent.newBuilder()
                .setNumerator(unsignedHigh)
                .setDenominator(denom)
                .build(),
            fakeRandom);
        assertWithMessage("numerator=%s denom=%s", unsignedHigh, denom)
            .that(capped.shouldExecute()).isTrue();
      }
    }
    assertThat(randomCalls.get()).isEqualTo(callsBefore);
  }

  @Test
  public void samplePercentZero_withUnsupportedSideChildAndChain_passesThroughOk()
      throws Exception {
    FilterRegistry reg = defaultRegistryWithStateful();
    EchoService service = new EchoService();
    String serverName = InProcessServerBuilder.generateName();

    // Server side: sample_percent=0 with client-only FaultFilter AND [RbacFilter, FaultFilter].
    CompositeFilterConfig serverCfg = parseComposite(reg, compositeAny(matcherList(
        headerMatcher("x-case", "single-zero",
            executeSampled("client-only", 0, faultAbort(Status.Code.INTERNAL))),
        headerMatcher("x-case", "chain-zero",
            executeSampledChain(0,
                child("rbac", denyAllRbac()),
                child("client-only", faultAbort(Status.Code.INTERNAL)))),
        headerMatcher("x-case", "single-hundred",
            executeSampled("client-only", 100, faultAbort(Status.Code.INTERNAL))))));
    Map<String, Filter> serverFilters = stageFilters(reg,
        Filter.collectAllFilterConfigs(
            ImmutableList.of(new NamedFilterConfig("comp", serverCfg)), null, true, reg));
    ServerInterceptor serverInterceptor;
    ServerBuildContext sCtx = new ServerBuildContext(serverFilters);
    try {
      serverInterceptor = CompositeFilter.INSTANCE.buildServerInterceptor(serverCfg, null, sCtx);
    } finally {
      sCtx.invalidate();
    }

    cleanup.register(InProcessServerBuilder.forName(serverName)
        .directExecutor()
        .addService(ServerInterceptors.intercept(service, serverInterceptor))
        .build()
        .start());
    ManagedChannel serverTestChannel = cleanup.register(
        InProcessChannelBuilder.forName(serverName).directExecutor().build());

    assertThat(unaryStatus(serverTestChannel, headers("x-case", "single-zero")))
        .isEqualTo(Status.OK);
    assertThat(unaryStatus(serverTestChannel, headers("x-case", "chain-zero")))
        .isEqualTo(Status.OK);
    assertThat(service.calls.get()).isEqualTo(2);
    Status serverUnavailable = unaryStatus(serverTestChannel, headers("x-case", "single-hundred"));
    assertThat(serverUnavailable.getCode()).isEqualTo(Status.Code.UNAVAILABLE);
    assertThat(serverUnavailable.getDescription()).contains("not supported on server side");

    // Client side: sample_percent=0 with server-only RbacFilter AND [FaultFilter, RbacFilter].
    EchoService clientBackend = new EchoService();
    String clientServerName = InProcessServerBuilder.generateName();
    cleanup.register(InProcessServerBuilder.forName(clientServerName)
        .directExecutor()
        .addService(clientBackend)
        .build()
        .start());
    ManagedChannel baseChannel = cleanup.register(
        InProcessChannelBuilder.forName(clientServerName).directExecutor().build());

    CompositeFilterConfig clientCfg = parseComposite(reg, compositeAny(matcherList(
        headerMatcher("x-case", "single-zero",
            executeSampled("server-only", 0, denyAllRbac())),
        headerMatcher("x-case", "chain-zero",
            executeSampledChain(0,
                child("fault", faultAbort(Status.Code.INTERNAL)),
                child("server-only", denyAllRbac()))),
        headerMatcher("x-case", "single-hundred",
            executeSampled("server-only", 100, denyAllRbac())))));
    Map<String, Filter> clientFilters = stageFilters(reg,
        Filter.collectAllFilterConfigs(
            ImmutableList.of(new NamedFilterConfig("comp", clientCfg)), null, false, reg));
    ClientInterceptor clientInterceptor;
    ClientBuildContext cCtx =
        new ClientBuildContext(fakeClock.getScheduledExecutorService(), clientFilters);
    try {
      clientInterceptor = CompositeFilter.INSTANCE.buildClientInterceptor(clientCfg, null, cCtx);
    } finally {
      cCtx.invalidate();
    }
    Channel intercepted = ClientInterceptors.intercept(baseChannel, clientInterceptor);

    assertThat(unaryStatus(intercepted, headers("x-case", "single-zero"))).isEqualTo(Status.OK);
    assertThat(unaryStatus(intercepted, headers("x-case", "chain-zero"))).isEqualTo(Status.OK);
    assertThat(clientBackend.calls.get()).isEqualTo(2);
    Status clientUnavailable = unaryStatus(intercepted, headers("x-case", "single-hundred"));
    assertThat(clientUnavailable.getCode()).isEqualTo(Status.Code.UNAVAILABLE);
    assertThat(clientUnavailable.getDescription()).contains("not supported on client side");
  }

  // -----------------------------------------------------------------------------------------------
  // Wrong-side filter chain short-circuit (#7)
  // -----------------------------------------------------------------------------------------------

  @Test
  public void unsupportedSecondFilterInChain_earlierFilterNeverBuilt_matchedRpcFailsUnavailable()
      throws Exception {
    FilterRegistry reg = defaultRegistryWithStateful();
    EchoService service = new EchoService();
    String serverName = InProcessServerBuilder.generateName();
    cleanup.register(InProcessServerBuilder.forName(serverName)
        .directExecutor()
        .addService(service)
        .build()
        .start());
    ManagedChannel baseChannel = cleanup.register(
        InProcessChannelBuilder.forName(serverName).directExecutor().build());

    // Client: [FaultFilter, RbacFilter] — activeFilters is empty, proving FaultFilter is never
    // looked up or built because the delegate is unsupported on client side.
    CompositeFilterConfig clientCfg = parseComposite(reg, compositeAnyRunning(executeChain(
        child("earlier-fault", faultAbort(Status.Code.ABORTED)),
        child("wrong-rbac", denyAllRbac()))));
    assertThat(clientCfg.directNestedFilterConfigs(false)).isEmpty();
    ClientBuildContext cCtx =
        new ClientBuildContext(fakeClock.getScheduledExecutorService(), Collections.emptyMap());
    ClientInterceptor clientInterceptor;
    try {
      clientInterceptor = CompositeFilter.INSTANCE.buildClientInterceptor(clientCfg, null, cCtx);
    } finally {
      cCtx.invalidate();
    }
    Status clientStatus = unaryStatus(
        ClientInterceptors.intercept(baseChannel, clientInterceptor), new Metadata());
    assertThat(clientStatus.getCode()).isEqualTo(Status.Code.UNAVAILABLE);
    assertThat(clientStatus.getDescription())
        .isEqualTo("Filter wrong-rbac is not supported on client side");
    assertThat(service.calls.get()).isEqualTo(0);

    // Server: [RbacFilter, FaultFilter] — activeFilters is empty, proving RbacFilter is never
    // looked up or built.
    CompositeFilterConfig serverCfg = parseComposite(reg, compositeAnyRunning(executeChain(
        child("earlier-rbac", denyAllRbac()),
        child("wrong-fault", faultAbort(Status.Code.ABORTED)))));
    assertThat(serverCfg.directNestedFilterConfigs(true)).isEmpty();
    ServerBuildContext sCtx = ServerBuildContext.empty();
    ServerInterceptor serverInterceptor;
    try {
      serverInterceptor = CompositeFilter.INSTANCE.buildServerInterceptor(serverCfg, null, sCtx);
    } finally {
      sCtx.invalidate();
    }
    String sName = InProcessServerBuilder.generateName();
    cleanup.register(InProcessServerBuilder.forName(sName)
        .directExecutor()
        .addService(ServerInterceptors.intercept(service, serverInterceptor))
        .build()
        .start());
    ManagedChannel sChan = cleanup.register(
        InProcessChannelBuilder.forName(sName).directExecutor().build());
    Status serverStatus = unaryStatus(sChan, new Metadata());
    assertThat(serverStatus.getCode()).isEqualTo(Status.Code.UNAVAILABLE);
    assertThat(serverStatus.getDescription())
        .isEqualTo("Filter wrong-fault is not supported on server side");
    assertThat(service.calls.get()).isEqualTo(0);
  }

  // -----------------------------------------------------------------------------------------------
  // Payload access propagation with real ExternalProcessorFilter (#8)
  // -----------------------------------------------------------------------------------------------

  @Test
  public void payloadAccess_nestedRealExternalProcessorAndNullInterceptorChild() {
    try (PropertyScope unused = withSystemProperty(EXT_PROC_FLAG, "true")) {
      String nullChildType = "type.googleapis.com/grpc.test.NullPayloadChild";
      NullPayloadChildProvider nullChildProvider = new NullPayloadChildProvider(nullChildType);
      FilterRegistry reg = FilterRegistry.newRegistry().register(
          new CompositeFilter.Provider(),
          stubbedChannelExtProcProvider(),
          new FaultFilter.Provider(),
          new RbacFilter.Provider(),
          nullChildProvider);

      Any extProcNone = extProcConfig(ProcessingMode.newBuilder()
          .setRequestBodyMode(ProcessingMode.BodySendMode.NONE)
          .setResponseBodyMode(ProcessingMode.BodySendMode.NONE)
          .build());
      Any extProcReq = extProcConfig(ProcessingMode.newBuilder()
          .setRequestBodyMode(ProcessingMode.BodySendMode.GRPC)
          .build());
      Any extProcResp = extProcConfig(ProcessingMode.newBuilder()
          .setResponseBodyMode(ProcessingMode.BodySendMode.GRPC)
          .setResponseTrailerMode(ProcessingMode.HeaderSendMode.SEND)
          .build());
      Any extProcBoth = extProcConfig(ProcessingMode.newBuilder()
          .setRequestBodyMode(ProcessingMode.BodySendMode.GRPC)
          .setResponseBodyMode(ProcessingMode.BodySendMode.GRPC)
          .setResponseTrailerMode(ProcessingMode.HeaderSendMode.SEND)
          .build());

      // Case 1: NONE body modes -> both flags false.
      CompositeFilterConfig noneCfg =
          parseComposite(reg, compositeAnyRunning(execute("ep-none", extProcNone)));
      assertPayloadFlags(reg, noneCfg, null, false, false);

      // Case 2: Request body GRPC -> request true, response false.
      CompositeFilterConfig reqCfg =
          parseComposite(reg, compositeAnyRunning(execute("ep-req", extProcReq)));
      assertPayloadFlags(reg, reqCfg, null, true, false);

      // Case 3: Response body GRPC -> request false, response true.
      CompositeFilterConfig respCfg =
          parseComposite(reg, compositeAnyRunning(execute("ep-resp", extProcResp)));
      assertPayloadFlags(reg, respCfg, null, false, true);

      // Case 4: Depth-2 nested composite propagates real ExternalProcessorFilter payload flags.
      CompositeFilterConfig nestedDepth2 = parseComposite(reg,
          compositeAnyRunning(execute("inner", compositeAnyRunning(execute("ep", extProcBoth)))));
      assertPayloadFlags(reg, nestedDepth2, null, true, true);

      // Case 5: Override replaces base config's payload requirements in both directions.
      CompositeFilterConfig faultOverride = parseCompositeOverride(
          reg, perRouteAnyRunning(execute("fault", faultAbort(Status.Code.INTERNAL))));
      CompositeFilterConfig extProcOverride = parseCompositeOverride(
          reg, perRouteAnyRunning(execute("ep-ov", extProcBoth)));
      assertPayloadFlags(reg, reqCfg, faultOverride, false, false);
      assertPayloadFlags(reg, noneCfg, extProcOverride, true, true);

      // Case 6: Wrong-side chain [ExternalProcessorFilter, RbacFilter] does NOT build ext_proc
      // and does NOT set payload flags.
      CompositeFilterConfig wrongSideChain = parseComposite(reg, compositeAnyRunning(executeChain(
          child("ep-wrong", extProcBoth), child("rbac-wrong", denyAllRbac()))));
      assertPayloadFlags(reg, wrongSideChain, null, false, false);

      // Case 7: Nested child requests both payload flags but returns null interceptor -> flags are
      // NOT merged into parent ClientBuildContext!
      CompositeFilterConfig nullChildCfg = parseComposite(reg, compositeAnyRunning(
          execute("null-child", Any.newBuilder().setTypeUrl(nullChildType).build())));
      assertPayloadFlags(reg, nullChildCfg, null, false, false);
      assertThat(nullChildProvider.buildCalls.get()).isEqualTo(1);
    }
  }

  private void assertPayloadFlags(
      FilterRegistry reg,
      CompositeFilterConfig base,
      @Nullable CompositeFilterConfig override,
      boolean expectedReq,
      boolean expectedResp) {
    List<VirtualHost> vhosts = override == null ? null : ImmutableList.of(VirtualHost.create(
        "vh", ImmutableList.of("example.com"), ImmutableList.of(),
        ImmutableMap.of("comp", override)));
    List<NamedFilterConfig> allConfigs = Filter.collectAllFilterConfigs(
        ImmutableList.of(new NamedFilterConfig("comp", base)), vhosts, false, reg);
    Map<String, Filter> active = stageFilters(reg, allConfigs);
    ClientBuildContext ctx =
        new ClientBuildContext(fakeClock.getScheduledExecutorService(), active);
    try {
      ClientInterceptor interceptor =
          CompositeFilter.INSTANCE.buildClientInterceptor(base, override, ctx);
      assertThat(interceptor).isNotNull();
      assertThat(ctx.requiresRequestPayloadAccess()).isEqualTo(expectedReq);
      assertThat(ctx.requiresResponsePayloadAccess()).isEqualTo(expectedResp);
    } finally {
      ctx.invalidate();
      Filter.closeAll(active.values());
    }
  }

  // -----------------------------------------------------------------------------------------------
  // MatchContext host, path, and method on client vs server (#9)
  // -----------------------------------------------------------------------------------------------

  @Test
  public void matchContext_clientIgnoresCallOptionsAuthority_andServerObservesIt()
      throws Exception {
    FilterRegistry reg = defaultRegistryWithStateful();
    EchoService service = new EchoService();
    String serverName = InProcessServerBuilder.generateName();

    CompositeFilterConfig serverCfg = parseComposite(reg, compositeAny(matcherList(
        celMatcher(
            "request.host == 'call-host.test'"
                + " && request.url_path == '/grpc.testing.SimpleService/UnaryRpc'"
                + " && request.method == 'POST'",
            execute("deny-call-host", denyAllRbac())),
        celMatcher(
            "request.host == 'channel-host.test'"
                + " && request.url_path == '/grpc.testing.SimpleService/UnaryRpc'"
                + " && request.method == 'POST'",
            skip()))));
    Map<String, Filter> serverFilters = stageFilters(reg,
        Filter.collectAllFilterConfigs(
            ImmutableList.of(new NamedFilterConfig("comp", serverCfg)), null, true, reg));
    ServerInterceptor serverInterceptor;
    ServerBuildContext sCtx = new ServerBuildContext(serverFilters);
    try {
      serverInterceptor = CompositeFilter.INSTANCE.buildServerInterceptor(serverCfg, null, sCtx);
    } finally {
      sCtx.invalidate();
    }
    cleanup.register(InProcessServerBuilder.forName(serverName)
        .directExecutor()
        .addService(ServerInterceptors.intercept(service, serverInterceptor))
        .build()
        .start());

    ManagedChannel rawChannel = cleanup.register(InProcessChannelBuilder.forName(serverName)
        .overrideAuthority("channel-host.test")
        .directExecutor()
        .build());

    CompositeFilterConfig clientCfg = parseComposite(reg, compositeAny(matcherList(
        celMatcher(
            "request.host == 'call-host.test'",
            execute("wrong-host-abort", faultAbort(Status.Code.DATA_LOSS))),
        celMatcher(
            "request.host == 'channel-host.test'"
                + " && request.url_path == '/grpc.testing.SimpleService/UnaryRpc'"
                + " && request.method == 'POST'",
            skip()))));
    Map<String, Filter> clientFilters = stageFilters(reg,
        Filter.collectAllFilterConfigs(
            ImmutableList.of(new NamedFilterConfig("comp", clientCfg)), null, false, reg));
    ClientInterceptor clientInterceptor;
    ClientBuildContext cCtx =
        new ClientBuildContext(fakeClock.getScheduledExecutorService(), clientFilters);
    try {
      clientInterceptor = CompositeFilter.INSTANCE.buildClientInterceptor(clientCfg, null, cCtx);
    } finally {
      cCtx.invalidate();
    }
    Channel channel = ClientInterceptors.intercept(rawChannel, clientInterceptor);

    // 1. Default authority: both client and server observe 'channel-host.test' -> OK.
    ClientCalls.blockingUnaryCall(
        channel, SimpleServiceGrpc.getUnaryRpcMethod(), CallOptions.DEFAULT,
        SimpleRequest.getDefaultInstance());
    assertThat(service.calls.get()).isEqualTo(1);

    // 2. Per-RPC CallOptions.withAuthority('call-host.test'):
    //    - Client matches next.authority() ('channel-host.test' -> skip, NOT DATA_LOSS!).
    //    - Server matches call.getAuthority() ('call-host.test' -> PERMISSION_DENIED from RBAC!).
    StatusRuntimeException ex = assertThrows(StatusRuntimeException.class,
        () -> ClientCalls.blockingUnaryCall(
            channel,
            SimpleServiceGrpc.getUnaryRpcMethod(),
            CallOptions.DEFAULT.withAuthority("call-host.test"),
            SimpleRequest.getDefaultInstance()));
    assertThat(ex.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);
    assertThat(service.calls.get()).isEqualTo(1);
  }

  // -----------------------------------------------------------------------------------------------
  // MatcherTree on_no_match fallthrough & streaming RPCs
  // -----------------------------------------------------------------------------------------------

  @Test
  public void matcherTreeFallthrough_andStreamingRpcs_clientAndServer() throws Exception {
    FilterRegistry reg = defaultRegistryWithStateful();
    EchoService service = new EchoService();
    String serverName = InProcessServerBuilder.generateName();

    // Prefix tree: "/a/b" -> nested matcher requiring x-inner=yes; "/a" -> skip; on_no_match ->
    // fault (client) / rbac (server).
    Matcher clientTree = headerTree("x-p", true,
        ImmutableMap.of(
            "/a/b", nested(matcherList(
                headerMatcher("x-inner", "yes",
                    execute("f", faultAbort(Status.Code.ABORTED))))),
            "/a", skip()),
        execute("fallback", faultAbort(Status.Code.FAILED_PRECONDITION)));
    Matcher serverTree = headerTree("x-s", false,
        ImmutableMap.of(
            "hit", nested(matcherList(headerMatcher("x-inner", "yes", skip())))),
        execute("deny-fallback", denyAllRbac()));

    CompositeFilterConfig serverCfg = parseComposite(reg, compositeAny(serverTree));
    Map<String, Filter> serverFilters = stageFilters(reg,
        Filter.collectAllFilterConfigs(
            ImmutableList.of(new NamedFilterConfig("comp", serverCfg)), null, true, reg));
    ServerInterceptor serverInterceptor;
    ServerBuildContext sCtx = new ServerBuildContext(serverFilters);
    try {
      serverInterceptor = CompositeFilter.INSTANCE.buildServerInterceptor(serverCfg, null, sCtx);
    } finally {
      sCtx.invalidate();
    }
    cleanup.register(InProcessServerBuilder.forName(serverName)
        .directExecutor()
        .addService(ServerInterceptors.intercept(service, serverInterceptor))
        .build()
        .start());
    ManagedChannel baseChannel = cleanup.register(
        InProcessChannelBuilder.forName(serverName).directExecutor().build());

    CompositeFilterConfig clientCfg = parseComposite(reg, compositeAny(clientTree));
    Map<String, Filter> clientFilters = stageFilters(reg,
        Filter.collectAllFilterConfigs(
            ImmutableList.of(new NamedFilterConfig("comp", clientCfg)), null, false, reg));
    ClientInterceptor clientInterceptor;
    ClientBuildContext cCtx =
        new ClientBuildContext(fakeClock.getScheduledExecutorService(), clientFilters);
    try {
      clientInterceptor = CompositeFilter.INSTANCE.buildClientInterceptor(clientCfg, null, cCtx);
    } finally {
      cCtx.invalidate();
    }
    Channel channel = ClientInterceptors.intercept(baseChannel, clientInterceptor);

    // Prefix "/a/b" matches, nested misses -> falls back to shorter prefix "/a" -> client skips;
    // server exact "hit" matches, nested misses -> falls through to on_no_match -> RBAC denies!
    assertThat(unaryStatus(channel, headers("x-p", "/a/b", "x-s", "hit")).getCode())
        .isEqualTo(Status.Code.PERMISSION_DENIED);
    // Both nested matchers hit on x-inner=yes -> client aborts with ABORTED.
    assertThat(unaryStatus(channel, headers("x-p", "/a/b", "x-s", "hit", "x-inner", "yes"))
        .getCode()).isEqualTo(Status.Code.ABORTED);
    // Client prefix miss -> on_no_match -> FAILED_PRECONDITION.
    assertThat(unaryStatus(channel, headers("x-p", "/z", "x-s", "hit", "x-inner", "yes"))
        .getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
    // Client shorter prefix "/a" + server exact "hit" + x-inner=yes -> OK!
    assertThat(unaryStatus(channel, headers("x-p", "/a/x", "x-s", "hit", "x-inner", "yes")))
        .isEqualTo(Status.OK);
    assertThat(service.calls.get()).isEqualTo(1);

    // Bidi streaming RPC with matching headers passes multiple messages through a single match.
    Channel bidiChan = ClientInterceptors.intercept(
        channel,
        MetadataUtils.newAttachHeadersInterceptor(
            headers("x-p", "/a/x", "x-s", "hit", "x-inner", "yes")));
    List<String> received = new ArrayList<>();
    SettableFuture<Status> bidiDone = SettableFuture.create();
    StreamObserver<SimpleRequest> reqs = SimpleServiceGrpc.newStub(bidiChan)
        .bidiStreamingRpc(new StreamObserver<SimpleResponse>() {
          @Override
          public void onNext(SimpleResponse value) {
            received.add(value.getResponseMessage());
          }

          @Override
          public void onError(Throwable t) {
            bidiDone.set(Status.fromThrowable(t));
          }

          @Override
          public void onCompleted() {
            bidiDone.set(Status.OK);
          }
        });
    reqs.onNext(SimpleRequest.newBuilder().setRequestMessage("m1").build());
    reqs.onNext(SimpleRequest.newBuilder().setRequestMessage("m2").build());
    reqs.onCompleted();
    assertThat(bidiDone.get(5, TimeUnit.SECONDS)).isEqualTo(Status.OK);
    assertThat(received).containsExactly("m1", "m2").inOrder();
  }

  // -----------------------------------------------------------------------------------------------
  // Defensive matcher failures (zero Mockito: uses @VisibleForTesting UnifiedMatcher() ctor)
  // -----------------------------------------------------------------------------------------------

  @Test
  public void defensiveMatcherFailures_clientAndServer() throws Exception {
    EchoService service = new EchoService();
    RuntimeException boom = new RuntimeException("matcher exploded");
    FilterDelegate unvisitedDelegate =
        new FilterDelegate(ImmutableList.of(), null, null, null);

    // 1. Matcher throws RuntimeException -> UNAVAILABLE with cause.
    UnifiedMatcher<FilterDelegate> throwingMatcher = new UnifiedMatcher<FilterDelegate>() {
      @Override
      public MatchResult<FilterDelegate> match(MatchContext context) {
        throw boom;
      }

      @Override
      public void forEachAction(Consumer<FilterDelegate> actionConsumer) {}
    };
    // 2. Real UnifiedMatcher with keep_matching=true yields matched=true with 2 actions -> INTERNAL
    Matcher twoActionProto = matcherList(
        headerMatcher("x-k", "1", skip().toBuilder().setKeepMatching(true).build()),
        headerMatcher("x-k", "1", skip()));
    UnifiedMatcher<FilterDelegate> twoActionsMatcher = UnifiedMatcher.fromProto(
        twoActionProto, /* allowKeepMatching= */ true, /* allowEmptyMatcher= */ false,
        actionCfg -> FilterDelegate.SKIP);

    // 3. Matcher returns a real FilterDelegate that was not visited by forEachAction -> INTERNAL.
    UnifiedMatcher<FilterDelegate> realSingleDelegateMatcher = UnifiedMatcher.fromProto(
        matcherFallingThroughTo(skip()),
        /* allowKeepMatching= */ false,
        /* allowEmptyMatcher= */ false,
        actionCfg -> unvisitedDelegate);
    UnifiedMatcher<FilterDelegate> unknownDelegateMatcher = new UnifiedMatcher<FilterDelegate>() {
      @Override
      public MatchResult<FilterDelegate> match(MatchContext context) {
        return realSingleDelegateMatcher.match(context);
      }

      @Override
      public void forEachAction(Consumer<FilterDelegate> actionConsumer) {}
    };

    Object[][] cases = new Object[][] {
        {"matcher throws RuntimeException", throwingMatcher, Status.Code.UNAVAILABLE,
            "composite filter matcher evaluation failed", boom},
        {"matched with 2 actions", twoActionsMatcher, Status.Code.INTERNAL,
            "composite filter: matcher succeeded but did not return actions", null},
        {"unknown delegate not in resolved map", unknownDelegateMatcher, Status.Code.INTERNAL,
            "no filter chain found for matched composite filter action", null},
    };

    String plainServerName = InProcessServerBuilder.generateName();
    cleanup.register(InProcessServerBuilder.forName(plainServerName)
        .directExecutor()
        .addService(service)
        .build()
        .start());
    ManagedChannel plainChannel = cleanup.register(
        InProcessChannelBuilder.forName(plainServerName).directExecutor().build());

    for (Object[] tc : cases) {
      String label = (String) tc[0];
      @SuppressWarnings("unchecked")
      UnifiedMatcher<FilterDelegate> fakeMatcher = (UnifiedMatcher<FilterDelegate>) tc[1];
      Status.Code expectedCode = (Status.Code) tc[2];
      String expectedDesc = (String) tc[3];
      Throwable expectedCause = (Throwable) tc[4];

      CompositeFilterConfig cfg =
          new CompositeFilterConfig(fakeMatcher, Matcher.getDefaultInstance());

      // Client side: check status code, description, and cause directly on ClientCall.Listener.
      ClientBuildContext cCtx =
          ClientBuildContext.forTesting(fakeClock.getScheduledExecutorService());
      ClientInterceptor clientInt;
      try {
        clientInt = CompositeFilter.INSTANCE.buildClientInterceptor(cfg, null, cCtx);
      } finally {
        cCtx.invalidate();
      }
      AtomicReference<Status> clientClosed = new AtomicReference<>();
      ClientCall<SimpleRequest, SimpleResponse> call = clientInt.interceptCall(
          SimpleServiceGrpc.getUnaryRpcMethod(), CallOptions.DEFAULT, plainChannel);
      call.start(new ClientCall.Listener<SimpleResponse>() {
        @Override
        public void onClose(Status status, Metadata trailers) {
          clientClosed.set(status);
        }
      }, headers("x-k", "1"));
      assertWithMessage("%s (client code)", label)
          .that(clientClosed.get().getCode()).isEqualTo(expectedCode);
      assertWithMessage("%s (client desc)", label)
          .that(clientClosed.get().getDescription()).contains(expectedDesc);
      if (expectedCause != null) {
        assertWithMessage("%s (client cause)", label)
            .that(clientClosed.get().getCause()).isSameInstanceAs(expectedCause);
      }

      // Server side: check status code and description over real in-process RPC.
      ServerBuildContext sCtx = ServerBuildContext.empty();
      ServerInterceptor serverInt;
      try {
        serverInt = CompositeFilter.INSTANCE.buildServerInterceptor(cfg, null, sCtx);
      } finally {
        sCtx.invalidate();
      }
      String sName = InProcessServerBuilder.generateName();
      cleanup.register(InProcessServerBuilder.forName(sName)
          .directExecutor()
          .addService(ServerInterceptors.intercept(service, serverInt))
          .build()
          .start());
      ManagedChannel sChan = cleanup.register(
          InProcessChannelBuilder.forName(sName).directExecutor().build());
      Status serverStatus = unaryStatus(sChan, headers("x-k", "1"));
      assertWithMessage("%s (server code)", label)
          .that(serverStatus.getCode()).isEqualTo(expectedCode);
      assertWithMessage("%s (server desc)", label)
          .that(serverStatus.getDescription()).contains(expectedDesc);
    }
    assertThat(service.calls.get()).isEqualTo(0);
  }

  // -----------------------------------------------------------------------------------------------
  // CompositeClientCall lifecycle contract & re-entrancy
  // -----------------------------------------------------------------------------------------------

  @Test
  public void compositeClientCall_preStartContract_failNoop_andReentrantStart() throws Exception {
    FilterRegistry reg = defaultRegistryWithStateful();
    EchoService service = new EchoService();
    String serverName = InProcessServerBuilder.generateName();
    cleanup.register(InProcessServerBuilder.forName(serverName)
        .directExecutor()
        .addService(service)
        .build()
        .start());
    ManagedChannel channel = cleanup.register(
        InProcessChannelBuilder.forName(serverName).directExecutor().build());

    CompositeFilterConfig cfg = parseComposite(reg, compositeAny(matcherList(
        headerMatcher("x-ok", "yes", skip()))));
    ClientBuildContext cCtx =
        ClientBuildContext.forTesting(fakeClock.getScheduledExecutorService());
    ClientInterceptor interceptor;
    try {
      interceptor = CompositeFilter.INSTANCE.buildClientInterceptor(cfg, null, cCtx);
    } finally {
      cCtx.invalidate();
    }

    // 1. Pre-start calls throw IllegalStateException("Not started"); toString & cancel are safe.
    ClientCall<SimpleRequest, SimpleResponse> unstarted = interceptor.interceptCall(
        SimpleServiceGrpc.getUnaryRpcMethod(), CallOptions.DEFAULT, channel);
    assertThat(unstarted.toString()).contains("delegate=null");
    assertThat(assertThrows(IllegalStateException.class, () -> unstarted.request(1)))
        .hasMessageThat().isEqualTo("Not started");
    assertThat(assertThrows(IllegalStateException.class, unstarted::halfClose))
        .hasMessageThat().isEqualTo("Not started");
    assertThat(assertThrows(IllegalStateException.class,
        () -> unstarted.sendMessage(SimpleRequest.getDefaultInstance())))
        .hasMessageThat().isEqualTo("Not started");
    assertThat(assertThrows(IllegalStateException.class,
        () -> unstarted.setMessageCompression(true)))
        .hasMessageThat().isEqualTo("Not started");
    assertThat(assertThrows(IllegalStateException.class, unstarted::isReady))
        .hasMessageThat().isEqualTo("Not started");
    assertThat(assertThrows(IllegalStateException.class, unstarted::getAttributes))
        .hasMessageThat().isEqualTo("Not started");
    // Pre-start cancel is a safe no-op.
    unstarted.cancel("cancelled before start", null);

    // 2. Unmatched start -> sets NOOP_CALL BEFORE onClose; double start throws Already started;
    //    subsequent stream methods are safe no-ops and isReady() is false.
    ClientCall<SimpleRequest, SimpleResponse> failedCall = interceptor.interceptCall(
        SimpleServiceGrpc.getUnaryRpcMethod(), CallOptions.DEFAULT, channel);
    AtomicReference<Status> closedStatus = new AtomicReference<>();
    AtomicBoolean readyDuringOnClose = new AtomicBoolean(true);
    failedCall.start(new ClientCall.Listener<SimpleResponse>() {
      @Override
      public void onClose(Status status, Metadata trailers) {
        closedStatus.set(status);
        // Re-entrant calls during onClose must hit NOOP_CALL cleanly.
        readyDuringOnClose.set(failedCall.isReady());
        failedCall.request(1);
        failedCall.cancel("from onClose", null);
      }
    }, new Metadata());
    assertThat(closedStatus.get().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
    assertThat(readyDuringOnClose.get()).isFalse();
    assertThat(assertThrows(IllegalStateException.class,
        () -> failedCall.start(new ClientCall.Listener<SimpleResponse>() {}, new Metadata())))
        .hasMessageThat().isEqualTo("Already started");
    // Post-close calls remain inert no-ops.
    failedCall.request(1);
    failedCall.sendMessage(SimpleRequest.getDefaultInstance());
    failedCall.halfClose();
    failedCall.cancel("after close", null);
    assertThat(failedCall.isReady()).isFalse();

    // 3. Re-entrant calls from listener during realCall.start() see the already-published delegate.
    Channel reentrantNext = new Channel() {
      @Override
      public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
          MethodDescriptor<ReqT, RespT> method, CallOptions callOptions) {
        ClientCall<ReqT, RespT> real = channel.newCall(method, callOptions);
        return new ClientCall<ReqT, RespT>() {
          @Override
          public void start(Listener<RespT> responseListener, Metadata headers) {
            real.start(responseListener, headers);
            // Invoke onReady synchronously inside start() before returning!
            responseListener.onReady();
          }

          @Override
          public void request(int numMessages) {
            real.request(numMessages);
          }

          @Override
          public void cancel(@Nullable String message, @Nullable Throwable cause) {
            real.cancel(message, cause);
          }

          @Override
          public void halfClose() {
            real.halfClose();
          }

          @Override
          public void sendMessage(ReqT message) {
            real.sendMessage(message);
          }

          @Override
          public boolean isReady() {
            return real.isReady();
          }
        };
      }

      @Override
      public String authority() {
        return channel.authority();
      }
    };

    SettableFuture<Status> reentrantStatus = SettableFuture.create();
    AtomicBoolean onReadyInvoked = new AtomicBoolean();
    ClientCall<SimpleRequest, SimpleResponse> reentrantCall = interceptor.interceptCall(
        SimpleServiceGrpc.getUnaryRpcMethod(), CallOptions.DEFAULT, reentrantNext);
    reentrantCall.start(new ClientCall.Listener<SimpleResponse>() {
      @Override
      public void onReady() {
        onReadyInvoked.set(true);
        // Must not throw "Not started": delegate is published before realCall.start().
        boolean unusedReady = reentrantCall.isReady();
        reentrantCall.request(1);
      }

      @Override
      public void onClose(Status status, Metadata trailers) {
        reentrantStatus.set(status);
      }
    }, headers("x-ok", "yes"));
    reentrantCall.sendMessage(SimpleRequest.getDefaultInstance());
    reentrantCall.halfClose();
    assertThat(onReadyInvoked.get()).isTrue();
    assertThat(reentrantStatus.get(5, TimeUnit.SECONDS)).isEqualTo(Status.OK);

    // 4. Bidi ClientResponseObserver: beforeStart sets onReadyHandler which calls
    //    setMessageCompression(true) and sends a request once started.
    SettableFuture<Status> streamDone = SettableFuture.create();
    AtomicBoolean readyHandlerRan = new AtomicBoolean();
    Channel intercepted = ClientInterceptors.intercept(channel, interceptor,
        MetadataUtils.newAttachHeadersInterceptor(headers("x-ok", "yes")));
    SimpleServiceGrpc.newStub(intercepted).bidiStreamingRpc(
        new ClientResponseObserver<SimpleRequest, SimpleResponse>() {
          @Override
          public void beforeStart(ClientCallStreamObserver<SimpleRequest> requestStream) {
            requestStream.setOnReadyHandler(() -> {
              if (readyHandlerRan.compareAndSet(false, true)) {
                requestStream.setMessageCompression(true);
                requestStream.onNext(SimpleRequest.getDefaultInstance());
                requestStream.onCompleted();
              }
            });
          }

          @Override
          public void onNext(SimpleResponse value) {}

          @Override
          public void onError(Throwable t) {
            streamDone.set(Status.fromThrowable(t));
          }

          @Override
          public void onCompleted() {
            streamDone.set(Status.OK);
          }
        });
    assertThat(streamDone.get(5, TimeUnit.SECONDS)).isEqualTo(Status.OK);
    assertThat(readyHandlerRan.get()).isTrue();
  }

  @Test
  public void compositeClientCall_cancelBeforeStart_thenStartThrowsIllegalStateException()
      throws Exception {
    FilterRegistry reg = defaultRegistryWithStateful();
    EchoService service = new EchoService();
    String serverName = InProcessServerBuilder.generateName();
    cleanup.register(InProcessServerBuilder.forName(serverName)
        .directExecutor()
        .addService(service)
        .build()
        .start());
    ManagedChannel channel = cleanup.register(
        InProcessChannelBuilder.forName(serverName).directExecutor().build());

    CompositeFilterConfig cfg = parseComposite(reg, compositeAny(matcherList(
        headerMatcher("x-ok", "yes", skip()))));
    ClientBuildContext cCtx =
        ClientBuildContext.forTesting(fakeClock.getScheduledExecutorService());
    ClientInterceptor interceptor;
    try {
      interceptor = CompositeFilter.INSTANCE.buildClientInterceptor(cfg, null, cCtx);
    } finally {
      cCtx.invalidate();
    }

    ClientCall<SimpleRequest, SimpleResponse> call = interceptor.interceptCall(
        SimpleServiceGrpc.getUnaryRpcMethod(), CallOptions.DEFAULT, channel);
    call.cancel("cancelled before start", null);

    // Per ClientCall.start() contract, calling start() after cancel() must throw
    // IllegalStateException and must NOT dispatch an RPC to the backend.
    assertThrows(IllegalStateException.class, () -> call.start(
        new ClientCall.Listener<SimpleResponse>() {}, headers("x-ok", "yes")));
    assertThat(service.calls.get()).isEqualTo(0);
  }

  @Test
  public void compositeClientCall_concurrentCancelDuringStart_cancelsOrPreventsRealCall()
      throws Exception {
    EchoService service = new EchoService();
    String serverName = InProcessServerBuilder.generateName();
    cleanup.register(InProcessServerBuilder.forName(serverName)
        .directExecutor()
        .addService(service)
        .build()
        .start());
    ManagedChannel channel = cleanup.register(
        InProcessChannelBuilder.forName(serverName).directExecutor().build());

    CountDownLatch enteredMatcher = new CountDownLatch(1);
    CountDownLatch cancelIssued = new CountDownLatch(1);
    UnifiedMatcher<FilterDelegate> realSkipMatcher = UnifiedMatcher.fromProto(
        matcherFallingThroughTo(skip()), false, false, actionCfg -> FilterDelegate.SKIP);
    UnifiedMatcher<FilterDelegate> pausingMatcher = new UnifiedMatcher<FilterDelegate>() {
      @Override
      public MatchResult<FilterDelegate> match(MatchContext context) {
        enteredMatcher.countDown();
        try {
          assertThat(cancelIssued.await(5, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new RuntimeException(e);
        }
        return realSkipMatcher.match(context);
      }

      @Override
      public void forEachAction(Consumer<FilterDelegate> actionConsumer) {
        actionConsumer.accept(FilterDelegate.SKIP);
      }
    };

    CompositeFilterConfig cfg = new CompositeFilterConfig(
        pausingMatcher, Matcher.getDefaultInstance());
    ClientBuildContext cCtx =
        ClientBuildContext.forTesting(fakeClock.getScheduledExecutorService());
    ClientInterceptor interceptor;
    try {
      interceptor = CompositeFilter.INSTANCE.buildClientInterceptor(cfg, null, cCtx);
    } finally {
      cCtx.invalidate();
    }

    ClientCall<SimpleRequest, SimpleResponse> call = interceptor.interceptCall(
        SimpleServiceGrpc.getUnaryRpcMethod(), CallOptions.DEFAULT, channel);
    SettableFuture<Status> closedStatus = SettableFuture.create();
    Thread canceller = new Thread(() -> {
      try {
        if (enteredMatcher.await(5, TimeUnit.SECONDS)) {
          call.cancel("concurrent cancel during start", null);
          cancelIssued.countDown();
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    });
    canceller.start();
    try {
      call.start(new ClientCall.Listener<SimpleResponse>() {
        @Override
        public void onClose(Status status, Metadata trailers) {
          closedStatus.set(status);
        }
      }, new Metadata());
    } finally {
      canceller.join(5000);
    }

    // If start() proceeded despite concurrent cancel(), sending a request would complete OK on the
    // backend — an orphaned active RPC whose cancellation was silently lost.
    call.request(1);
    call.sendMessage(SimpleRequest.getDefaultInstance());
    call.halfClose();
    Status finalStatus = closedStatus.get(5, TimeUnit.SECONDS);
    assertThat(finalStatus.getCode()).isEqualTo(Status.Code.CANCELLED);
  }

  @Test
  public void nestedCompositeWithUnsetMatcher_passthroughAndZeroNpe_clientAndServer()
      throws Exception {
    FilterRegistry reg = defaultRegistryWithStateful();
    EchoService service = new EchoService();
    String serverName = InProcessServerBuilder.generateName();

    Any unsetInnerComposite = Any.pack(ExtensionWithMatcher.newBuilder()
        .setExtensionConfig(TypedExtensionConfig.newBuilder()
            .setName("composite")
            .setTypedConfig(Any.pack(Composite.getDefaultInstance())))
        .build());
    CompositeFilterConfig outerCfg = parseComposite(reg, compositeAnyRunning(
        execute("inner-unset", unsetInnerComposite)));

    // Client side.
    List<NamedFilterConfig> clientAll = Filter.collectAllFilterConfigs(
        ImmutableList.of(new NamedFilterConfig("outer", outerCfg)), null, false, reg);
    Map<String, Filter> clientActive = stageFilters(reg, clientAll);
    ClientBuildContext cCtx =
        new ClientBuildContext(fakeClock.getScheduledExecutorService(), clientActive);
    ClientInterceptor clientInterceptor;
    try {
      clientInterceptor = CompositeFilter.INSTANCE.buildClientInterceptor(outerCfg, null, cCtx);
    } finally {
      cCtx.invalidate();
    }

    // Server side.
    List<NamedFilterConfig> serverAll = Filter.collectAllFilterConfigs(
        ImmutableList.of(new NamedFilterConfig("outer", outerCfg)), null, true, reg);
    Map<String, Filter> serverActive = stageFilters(reg, serverAll);
    ServerBuildContext sCtx = new ServerBuildContext(serverActive);
    ServerInterceptor serverInterceptor;
    try {
      serverInterceptor = CompositeFilter.INSTANCE.buildServerInterceptor(outerCfg, null, sCtx);
    } finally {
      sCtx.invalidate();
    }

    cleanup.register(InProcessServerBuilder.forName(serverName)
        .directExecutor()
        .addService(ServerInterceptors.intercept(service, serverInterceptor))
        .build()
        .start());
    ManagedChannel channel = cleanup.register(
        InProcessChannelBuilder.forName(serverName).directExecutor().build());
    Channel intercepted = ClientInterceptors.intercept(channel, clientInterceptor);

    assertThat(unaryStatus(intercepted, new Metadata()).getCode()).isEqualTo(Status.Code.OK);
    assertThat(service.calls.get()).isEqualTo(1);
  }

  @Test
  public void innerCompositeSkipFilter_skipsOnlyInnerComposite_outerSiblingStillExecutes()
      throws Exception {
    FilterRegistry reg = defaultRegistryWithStateful();
    EchoService service = new EchoService();
    String serverName = InProcessServerBuilder.generateName();

    // Inner composite matches x-skip=yes -> SkipFilter.
    Any innerComposite = compositeAny(matcherList(headerMatcher("x-skip", "yes", skip())));

    // Client: outer composite executes filter_chain [innerComposite -> SkipFilter, faultAbort].
    // SkipFilter must skip ONLY innerComposite; sibling faultAbort MUST still execute!
    CompositeFilterConfig clientOuter = parseComposite(reg, compositeAnyRunning(
        executeChain(
            child("inner", innerComposite),
            child("sibling-fault", faultAbort(Status.Code.ABORTED)))));
    List<NamedFilterConfig> clientAll = Filter.collectAllFilterConfigs(
        ImmutableList.of(new NamedFilterConfig("outer", clientOuter)), null, false, reg);
    Map<String, Filter> clientActive = stageFilters(reg, clientAll);
    ClientBuildContext cCtx =
        new ClientBuildContext(fakeClock.getScheduledExecutorService(), clientActive);
    ClientInterceptor clientInterceptor;
    try {
      clientInterceptor =
          CompositeFilter.INSTANCE.buildClientInterceptor(clientOuter, null, cCtx);
    } finally {
      cCtx.invalidate();
    }

    // Server: outer composite executes filter_chain [innerComposite -> SkipFilter, denyAllRbac].
    // SkipFilter must skip ONLY innerComposite; sibling denyAllRbac MUST still execute!
    CompositeFilterConfig serverOuter = parseComposite(reg, compositeAnyRunning(
        executeChain(
            child("inner", innerComposite),
            child("sibling-rbac", denyAllRbac()))));
    List<NamedFilterConfig> serverAll = Filter.collectAllFilterConfigs(
        ImmutableList.of(new NamedFilterConfig("outer", serverOuter)), null, true, reg);
    Map<String, Filter> serverActive = stageFilters(reg, serverAll);
    ServerBuildContext sCtx = new ServerBuildContext(serverActive);
    ServerInterceptor serverInterceptor;
    try {
      serverInterceptor =
          CompositeFilter.INSTANCE.buildServerInterceptor(serverOuter, null, sCtx);
    } finally {
      sCtx.invalidate();
    }

    cleanup.register(InProcessServerBuilder.forName(serverName)
        .directExecutor()
        .addService(ServerInterceptors.intercept(service, serverInterceptor))
        .build()
        .start());
    ManagedChannel channel = cleanup.register(
        InProcessChannelBuilder.forName(serverName).directExecutor().build());

    // Client test: outer composite -> inner skips -> sibling fault aborts with ABORTED.
    Channel clientIntercepted = ClientInterceptors.intercept(channel, clientInterceptor);
    assertThat(unaryStatus(clientIntercepted, headers("x-skip", "yes")).getCode())
        .isEqualTo(Status.Code.ABORTED);
    assertThat(service.calls.get()).isEqualTo(0);

    // Server test (bypassing client fault): outer composite -> inner skips -> sibling RBAC denies.
    assertThat(unaryStatus(channel, headers("x-skip", "yes")).getCode())
        .isEqualTo(Status.Code.PERMISSION_DENIED);
    assertThat(service.calls.get()).isEqualTo(0);
  }

  @Test
  public void rawMessageClientInterceptor_nestedExtProc_passesThroughUnaryAndBidiOnOtherBranches()
      throws Exception {
    try (PropertyScope extProcFlag = withSystemProperty(EXT_PROC_FLAG, "true")) {
      StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();
      FilterRegistry reg = FilterRegistry.newRegistry().register(
          new CompositeFilter.Provider(),
          stubbedChannelExtProcProvider(),
          statefulProvider,
          new FaultFilter.Provider(),
          new RouterFilter.Provider());

      Any extProcBoth = extProcConfig(ProcessingMode.newBuilder()
          .setRequestBodyMode(ProcessingMode.BodySendMode.GRPC)
          .setResponseBodyMode(ProcessingMode.BodySendMode.GRPC)
          .setResponseTrailerMode(ProcessingMode.HeaderSendMode.SEND)
          .build());
      CompositeFilterConfig cfg = parseComposite(reg, compositeAny(matcherList(
          headerMatcher("x-branch", "skip", skip()),
          headerMatcher("x-branch", "sampled-zero", executeSampled("ep-zero", 0, extProcBoth)),
          headerMatcher("x-branch", "stateful",
              execute("sf", Any.newBuilder().setTypeUrl(StatefulFilter.DEFAULT_TYPE_URL).build())),
          headerMatcher("x-branch", "ext-proc", execute("ep", extProcBoth)))));

      List<NamedFilterConfig> all = Filter.collectAllFilterConfigs(
          ImmutableList.of(new NamedFilterConfig("comp", cfg)), null, false, reg);
      Map<String, Filter> active = stageFilters(reg, all);
      ClientBuildContext cCtx =
          new ClientBuildContext(fakeClock.getScheduledExecutorService(), active);
      ClientInterceptor compositeInterceptor;
      boolean reqPayload;
      boolean respPayload;
      try {
        compositeInterceptor = CompositeFilter.INSTANCE.buildClientInterceptor(cfg, null, cCtx);
        reqPayload = cCtx.requiresRequestPayloadAccess();
        respPayload = cCtx.requiresResponsePayloadAccess();
      } finally {
        cCtx.invalidate();
      }
      assertThat(reqPayload).isTrue();
      assertThat(respPayload).isTrue();

      ClientInterceptor chain = Filter.combineClientInterceptors(ImmutableList.of(
          new XdsNameResolver.RawMessageClientInterceptor(reqPayload, respPayload),
          compositeInterceptor));

      EchoService service = new EchoService();
      String serverName = InProcessServerBuilder.generateName();
      cleanup.register(InProcessServerBuilder.forName(serverName)
          .directExecutor()
          .addService(service)
          .build()
          .start());
      ManagedChannel channel = cleanup.register(
          InProcessChannelBuilder.forName(serverName).directExecutor().build());
      Channel intercepted = ClientInterceptors.intercept(channel, chain);

      // 1. Unary RPC on SkipFilter, sample_percent=0, and non-ext_proc StatefulFilter branches.
      for (String branch : Arrays.asList("skip", "sampled-zero", "stateful")) {
        SimpleResponse resp = SimpleServiceGrpc.newBlockingStub(intercepted)
            .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(
                headers("x-branch", branch)))
            .unaryRpc(SimpleRequest.newBuilder().setRequestMessage("hello-" + branch).build());
        assertThat(resp.getResponseMessage()).isEqualTo("ok");
      }

      // 2. Unmatched branch fails cleanly with UNAVAILABLE (no ClassCastException).
      Status unmatchedStatus = unaryStatus(intercepted, headers("x-branch", "unmatched"));
      assertThat(unmatchedStatus.getCode()).isEqualTo(Status.Code.UNAVAILABLE);
      assertThat(unmatchedStatus.getDescription()).contains("no match");

      // 3. Bidi streaming RPC on SkipFilter, sample_percent=0, and StatefulFilter branches.
      for (String branch : Arrays.asList("skip", "sampled-zero", "stateful")) {
        List<String> received = new ArrayList<>();
        SettableFuture<Status> done = SettableFuture.create();
        StreamObserver<SimpleRequest> reqObserver = SimpleServiceGrpc.newStub(intercepted)
            .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(
                headers("x-branch", branch)))
            .bidiStreamingRpc(new StreamObserver<SimpleResponse>() {
              @Override
              public void onNext(SimpleResponse value) {
                received.add(value.getResponseMessage());
              }

              @Override
              public void onError(Throwable t) {
                done.set(Status.fromThrowable(t));
              }

              @Override
              public void onCompleted() {
                done.set(Status.OK);
              }
            });
        reqObserver.onNext(SimpleRequest.newBuilder().setRequestMessage("m1-" + branch).build());
        reqObserver.onNext(SimpleRequest.newBuilder().setRequestMessage("m2-" + branch).build());
        reqObserver.onCompleted();
        assertThat(done.get(5, TimeUnit.SECONDS)).isEqualTo(Status.OK);
        assertThat(received).containsExactly("m1-" + branch, "m2-" + branch).inOrder();
      }
    }
  }

  @Test
  public void multipleCompositeFiltersInSameChain_orderIndependentOverridesAndPayloadFlags()
      throws Exception {
    try (PropertyScope extProcFlag = withSystemProperty(EXT_PROC_FLAG, "true")) {
      List<String> executionOrder = new ArrayList<>();
      String tagType = "type.googleapis.com/grpc.test.TaggingFilter";
      Filter.Provider taggingProvider = new Filter.Provider() {
        @Override
        public String[] typeUrls() {
          return new String[] {tagType};
        }

        @Override
        public boolean isClientFilter() {
          return true;
        }

        @Override
        public boolean isServerFilter() {
          return true;
        }

        @Override
        public Filter newInstance(FilterContext context) {
          final String filterName = context.filterName();
          return new Filter() {
            @Override
            public ClientInterceptor buildClientInterceptor(
                FilterConfig cfg, @Nullable FilterConfig override, ClientBuildContext ctx) {
              return new ClientInterceptor() {
                @Override
                public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
                    MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
                  executionOrder.add("client:" + filterName);
                  return next.newCall(method, callOptions);
                }
              };
            }

            @Override
            public ServerInterceptor buildServerInterceptor(
                FilterConfig cfg, @Nullable FilterConfig override, ServerBuildContext ctx) {
              return new ServerInterceptor() {
                @Override
                public <ReqT, RespT> io.grpc.ServerCall.Listener<ReqT> interceptCall(
                    io.grpc.ServerCall<ReqT, RespT> call,
                    Metadata headers,
                    io.grpc.ServerCallHandler<ReqT, RespT> next) {
                  executionOrder.add("server:" + filterName);
                  return next.startCall(call, headers);
                }
              };
            }
          };
        }

        @Override
        public ConfigOrError<FilterConfig> parseFilterConfig(
            Message rawProtoMessage, FilterConfigParseContext context) {
          return ConfigOrError.fromConfig(() -> tagType);
        }

        @Override
        public ConfigOrError<FilterConfig> parseFilterConfigOverride(
            Message rawProtoMessage, FilterConfigParseContext context) {
          return ConfigOrError.fromConfig(() -> tagType);
        }
      };

      FilterRegistry reg = FilterRegistry.newRegistry().register(
          new CompositeFilter.Provider(),
          taggingProvider,
          stubbedChannelExtProcProvider(),
          new RouterFilter.Provider());

      Any tagAny = Any.newBuilder().setTypeUrl(tagType).build();
      Any extProcReqOnly = extProcConfig(ProcessingMode.newBuilder()
          .setRequestBodyMode(ProcessingMode.BodySendMode.GRPC)
          .setResponseBodyMode(ProcessingMode.BodySendMode.NONE)
          .build());

      CompositeFilterConfig comp1 = parseComposite(reg, compositeAny(matcherList(
          headerMatcher("x-run", "tag", execute("first", tagAny)),
          headerMatcher("x-run", "ep", execute("ep", extProcReqOnly)))));
      CompositeFilterConfig comp2 = parseComposite(reg, compositeAnyRunning(
          execute("second", tagAny)));
      // Override targeting ONLY comp1 by name.
      CompositeFilterConfig comp1Override = parseCompositeOverride(reg, perRouteAnyRunning(
          execute("first-override", tagAny)));

      List<NamedFilterConfig> hcm = ImmutableList.of(
          new NamedFilterConfig("comp1", comp1),
          new NamedFilterConfig("comp2", comp2));
      VirtualHost vhost = VirtualHost.create(
          "vh",
          ImmutableList.of("*"),
          ImmutableList.of(Route.forNonForwardingAction(
              RouteMatch.withPathExactOnly("/svc/m"), ImmutableMap.of("comp1", comp1Override))),
          ImmutableMap.of());

      // Client build: comp1 (no override) requires req payload; comp2 does not.
      Map<String, Filter> active = stageFilters(reg,
          Filter.collectAllFilterConfigs(hcm, ImmutableList.of(vhost), false, reg));
      ClientBuildContext ctx1 =
          new ClientBuildContext(fakeClock.getScheduledExecutorService(), active);
      ClientBuildContext ctx2 =
          new ClientBuildContext(fakeClock.getScheduledExecutorService(), active);
      ClientInterceptor c1;
      ClientInterceptor c2;
      try {
        c1 = CompositeFilter.INSTANCE.buildClientInterceptor(comp1, null, ctx1);
        c2 = CompositeFilter.INSTANCE.buildClientInterceptor(comp2, null, ctx2);
        assertThat(ctx1.requiresRequestPayloadAccess()).isTrue();
        assertThat(ctx1.requiresResponsePayloadAccess()).isFalse();
        assertThat(ctx2.requiresRequestPayloadAccess()).isFalse();
        assertThat(ctx2.requiresResponsePayloadAccess()).isFalse();
      } finally {
        ctx1.invalidate();
        ctx2.invalidate();
      }

      // Server build: comp1 gets override ("first-override"), comp2 keeps top-level ("second").
      Map<String, Filter> serverActive = stageFilters(reg,
          Filter.collectAllFilterConfigs(hcm, ImmutableList.of(vhost), true, reg));
      ServerBuildContext sCtx1 = new ServerBuildContext(serverActive);
      ServerBuildContext sCtx2 = new ServerBuildContext(serverActive);
      ServerInterceptor s1;
      ServerInterceptor s2;
      try {
        s1 = CompositeFilter.INSTANCE.buildServerInterceptor(comp1, comp1Override, sCtx1);
        s2 = CompositeFilter.INSTANCE.buildServerInterceptor(comp2, null, sCtx2);
      } finally {
        sCtx1.invalidate();
        sCtx2.invalidate();
      }

      EchoService service = new EchoService();
      String serverName = InProcessServerBuilder.generateName();
      cleanup.register(InProcessServerBuilder.forName(serverName)
          .directExecutor()
          .addService(ServerInterceptors.intercept(service,
              Filter.combineServerInterceptors(ImmutableList.of(s1, s2))))
          .build()
          .start());
      ManagedChannel channel = cleanup.register(
          InProcessChannelBuilder.forName(serverName).directExecutor().build());
      Channel intercepted = ClientInterceptors.intercept(channel,
          Filter.combineClientInterceptors(ImmutableList.of(c1, c2)));

      assertThat(unaryStatus(intercepted, headers("x-run", "tag")).getCode())
          .isEqualTo(Status.Code.OK);
      assertThat(executionOrder).containsExactly(
          "client:first", "client:second", "server:first-override", "server:second").inOrder();
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Helpers & minimal stub providers for edge-case testing
  // -----------------------------------------------------------------------------------------------

  private static List<String> stateKeys(List<NamedFilterConfig> configs) {
    List<String> keys = new ArrayList<>(configs.size());
    for (NamedFilterConfig cfg : configs) {
      keys.add(cfg.filterStateKey());
    }
    return keys;
  }

  private static final class NestedStubConfig implements FilterConfig {
    private final String typeUrl;
    private final List<NamedFilterConfig> nested;

    NestedStubConfig(String typeUrl, List<NamedFilterConfig> nested) {
      this.typeUrl = typeUrl;
      this.nested = nested;
    }

    @Override
    public String typeUrl() {
      return typeUrl;
    }

    @Override
    public List<NamedFilterConfig> directNestedFilterConfigs(boolean isServer) {
      return nested;
    }
  }

  private static final class DistinctNestedOverrideConfig implements FilterConfig {
    private final String typeUrl;
    private final List<NamedFilterConfig> nested;

    DistinctNestedOverrideConfig(String typeUrl, List<NamedFilterConfig> nested) {
      this.typeUrl = typeUrl;
      this.nested = nested;
    }

    @Override
    public String typeUrl() {
      return typeUrl;
    }

    @Override
    public List<NamedFilterConfig> directNestedFilterConfigs(boolean isServer) {
      return nested;
    }
  }

  private static final class MultiTypeStubProvider implements Filter.Provider {
    private final String[] typeUrls;

    MultiTypeStubProvider(String... typeUrls) {
      this.typeUrls = typeUrls;
    }

    @Override
    public String[] typeUrls() {
      return typeUrls;
    }

    @Override
    public boolean isClientFilter() {
      return true;
    }

    @Override
    public boolean isServerFilter() {
      return true;
    }

    @Override
    public Filter newInstance(FilterContext context) {
      return new Filter() {};
    }

    @Override
    public ConfigOrError<? extends FilterConfig> parseFilterConfig(
        Message rawProtoMessage, FilterConfigParseContext context) {
      return ConfigOrError.fromConfig(new NestedStubConfig(typeUrls[0], ImmutableList.of()));
    }

    @Override
    public ConfigOrError<? extends FilterConfig> parseFilterConfigOverride(
        Message rawProtoMessage, FilterConfigParseContext context) {
      return ConfigOrError.fromConfig(
          new DistinctNestedOverrideConfig(typeUrls[typeUrls.length - 1], ImmutableList.of()));
    }
  }

  private static final class DisabledStubProvider implements Filter.Provider {
    private final String typeUrl;

    DisabledStubProvider(String typeUrl) {
      this.typeUrl = typeUrl;
    }

    @Override
    public String[] typeUrls() {
      return new String[] {typeUrl};
    }

    @Override
    public Filter newInstance(FilterContext context) {
      throw new AssertionError("Disabled provider must never be instantiated");
    }

    @Override
    public ConfigOrError<? extends FilterConfig> parseFilterConfig(
        Message rawProtoMessage, FilterConfigParseContext context) {
      throw new AssertionError("Disabled provider must never parse");
    }

    @Override
    public ConfigOrError<? extends FilterConfig> parseFilterConfigOverride(
        Message rawProtoMessage, FilterConfigParseContext context) {
      throw new AssertionError("Disabled provider must never parse override");
    }
  }

  @Test
  public void compositeClientCall_reentrantCancelInListenerCallbacks_flushedAfterStartReturns() {
    UnifiedMatcher<FilterDelegate> skipMatcher = UnifiedMatcher.fromProto(
        matcherFallingThroughTo(skip()), false, false, actionCfg -> FilterDelegate.SKIP);
    CompositeFilterConfig cfg =
        new CompositeFilterConfig(skipMatcher, Matcher.getDefaultInstance());
    ClientBuildContext cCtx =
        ClientBuildContext.forTesting(fakeClock.getScheduledExecutorService());
    ClientInterceptor interceptor;
    try {
      interceptor = CompositeFilter.INSTANCE.buildClientInterceptor(cfg, null, cCtx);
    } finally {
      cCtx.invalidate();
    }

    for (boolean inOnHeaders : Arrays.asList(true, false)) {
      AtomicBoolean insideStart = new AtomicBoolean();
      AtomicBoolean cancelledBeforeStartReturned = new AtomicBoolean();
      AtomicReference<String> observedMsg = new AtomicReference<>();
      AtomicReference<Throwable> observedCause = new AtomicReference<>();
      AtomicInteger cancelCount = new AtomicInteger();
      Throwable firstCause = new RuntimeException("first-cause");
      Throwable secondCause = new RuntimeException("second-cause");

      Channel fakeChannel = new Channel() {
        @Override
        public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
            MethodDescriptor<ReqT, RespT> methodDescriptor, CallOptions callOptions) {
          return new ClientCall<ReqT, RespT>() {
            @Override
            public void start(Listener<RespT> responseListener, Metadata headers) {
              insideStart.set(true);
              try {
                if (inOnHeaders) {
                  responseListener.onHeaders(new Metadata());
                } else {
                  responseListener.onClose(Status.OK, new Metadata());
                }
              } finally {
                insideStart.set(false);
              }
            }

            @Override
            public void request(int numMessages) {}

            @Override
            public void cancel(@Nullable String message, @Nullable Throwable cause) {
              if (insideStart.get()) {
                cancelledBeforeStartReturned.set(true);
              }
              cancelCount.incrementAndGet();
              observedMsg.set(message);
              observedCause.set(cause);
            }

            @Override
            public void halfClose() {}

            @Override
            public void sendMessage(ReqT message) {}
          };
        }

        @Override
        public String authority() {
          return "example.com";
        }
      };

      ClientCall<SimpleRequest, SimpleResponse> call = interceptor.interceptCall(
          SimpleServiceGrpc.getUnaryRpcMethod(), CallOptions.DEFAULT, fakeChannel);
      call.start(new ClientCall.Listener<SimpleResponse>() {
        @Override
        public void onHeaders(Metadata headers) {
          if (inOnHeaders) {
            call.cancel("first-reentrant", firstCause);
            call.cancel("second-reentrant", secondCause);
          }
        }

        @Override
        public void onClose(Status status, Metadata trailers) {
          if (!inOnHeaders) {
            call.cancel("first-reentrant", firstCause);
            call.cancel("second-reentrant", secondCause);
          }
        }
      }, new Metadata());

      assertWithMessage("inOnHeaders=%s", inOnHeaders)
          .that(cancelledBeforeStartReturned.get()).isFalse();
      assertWithMessage("inOnHeaders=%s", inOnHeaders).that(cancelCount.get()).isEqualTo(1);
      assertWithMessage("inOnHeaders=%s", inOnHeaders)
          .that(observedMsg.get()).isEqualTo("first-reentrant");
      assertWithMessage("inOnHeaders=%s", inOnHeaders)
          .that(observedCause.get()).isSameInstanceAs(firstCause);
    }
  }

  @Test
  public void compositeClientCall_concurrentCancelWindow1bAndWindow2_defersAndPreservesFirst()
      throws Exception {
    UnifiedMatcher<FilterDelegate> skipMatcher = UnifiedMatcher.fromProto(
        matcherFallingThroughTo(skip()), false, false, actionCfg -> FilterDelegate.SKIP);
    CompositeFilterConfig cfg =
        new CompositeFilterConfig(skipMatcher, Matcher.getDefaultInstance());
    ClientBuildContext cCtx =
        ClientBuildContext.forTesting(fakeClock.getScheduledExecutorService());
    ClientInterceptor interceptor;
    try {
      interceptor = CompositeFilter.INSTANCE.buildClientInterceptor(cfg, null, cCtx);
    } finally {
      cCtx.invalidate();
    }

    // Window 1b: cancel during next.newCall(...) before realCall.start() is called.
    {
      CountDownLatch enteredNewCall = new CountDownLatch(1);
      CountDownLatch cancelDone = new CountDownLatch(1);
      AtomicBoolean realStartCalled = new AtomicBoolean();
      AtomicReference<String> cancelMsg = new AtomicReference<>();
      AtomicReference<Throwable> cancelCause = new AtomicReference<>();
      AtomicReference<Status> closedStatus = new AtomicReference<>();
      Throwable firstCause = new RuntimeException("w1b-first");
      Throwable secondCause = new RuntimeException("w1b-second");

      Channel window1bChannel = new Channel() {
        @Override
        public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
            MethodDescriptor<ReqT, RespT> methodDescriptor, CallOptions callOptions) {
          enteredNewCall.countDown();
          try {
            assertThat(cancelDone.await(5, TimeUnit.SECONDS)).isTrue();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
          }
          return new ClientCall<ReqT, RespT>() {
            @Override
            public void start(Listener<RespT> responseListener, Metadata headers) {
              realStartCalled.set(true);
            }

            @Override
            public void request(int numMessages) {}

            @Override
            public void cancel(@Nullable String message, @Nullable Throwable cause) {
              cancelMsg.set(message);
              cancelCause.set(cause);
            }

            @Override
            public void halfClose() {}

            @Override
            public void sendMessage(ReqT message) {}
          };
        }

        @Override
        public String authority() {
          return "example.com";
        }
      };

      ClientCall<SimpleRequest, SimpleResponse> call = interceptor.interceptCall(
          SimpleServiceGrpc.getUnaryRpcMethod(), CallOptions.DEFAULT, window1bChannel);
      Thread canceller = new Thread(() -> {
        try {
          if (enteredNewCall.await(5, TimeUnit.SECONDS)) {
            call.cancel("w1b-first-msg", firstCause);
            call.cancel("w1b-second-msg", secondCause);
            cancelDone.countDown();
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      canceller.start();
      try {
        call.start(new ClientCall.Listener<SimpleResponse>() {
          @Override
          public void onClose(Status status, Metadata trailers) {
            closedStatus.set(status);
          }
        }, new Metadata());
      } finally {
        canceller.join(5000);
      }

      assertThat(realStartCalled.get()).isFalse();
      assertThat(cancelMsg.get()).isEqualTo("w1b-first-msg");
      assertThat(cancelCause.get()).isSameInstanceAs(firstCause);
      assertThat(closedStatus.get().getCode()).isEqualTo(Status.Code.CANCELLED);
      assertThat(closedStatus.get().getDescription()).isEqualTo("w1b-first-msg");
      assertThat(closedStatus.get().getCause()).isSameInstanceAs(firstCause);
    }

    // Window 2: cancel while blocked inside realCall.start(...) — must NOT call realCall.cancel()
    // before realCall.start() returns, and MUST flush immediately after with first msg/cause.
    {
      CountDownLatch enteredStart = new CountDownLatch(1);
      CountDownLatch cancelDone = new CountDownLatch(1);
      AtomicBoolean insideStart = new AtomicBoolean();
      AtomicBoolean cancelledDuringStart = new AtomicBoolean();
      AtomicReference<String> cancelMsg = new AtomicReference<>();
      AtomicReference<Throwable> cancelCause = new AtomicReference<>();
      AtomicInteger cancelCount = new AtomicInteger();
      Throwable firstCause = new RuntimeException("w2-first");
      Throwable secondCause = new RuntimeException("w2-second");

      Channel window2Channel = new Channel() {
        @Override
        public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
            MethodDescriptor<ReqT, RespT> methodDescriptor, CallOptions callOptions) {
          return new ClientCall<ReqT, RespT>() {
            @Override
            public void start(Listener<RespT> responseListener, Metadata headers) {
              insideStart.set(true);
              enteredStart.countDown();
              try {
                assertThat(cancelDone.await(5, TimeUnit.SECONDS)).isTrue();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
              } finally {
                insideStart.set(false);
              }
            }

            @Override
            public void request(int numMessages) {}

            @Override
            public void cancel(@Nullable String message, @Nullable Throwable cause) {
              if (insideStart.get()) {
                cancelledDuringStart.set(true);
              }
              cancelCount.incrementAndGet();
              cancelMsg.set(message);
              cancelCause.set(cause);
            }

            @Override
            public void halfClose() {}

            @Override
            public void sendMessage(ReqT message) {}
          };
        }

        @Override
        public String authority() {
          return "example.com";
        }
      };

      ClientCall<SimpleRequest, SimpleResponse> call = interceptor.interceptCall(
          SimpleServiceGrpc.getUnaryRpcMethod(), CallOptions.DEFAULT, window2Channel);
      Thread canceller = new Thread(() -> {
        try {
          if (enteredStart.await(5, TimeUnit.SECONDS)) {
            call.cancel("w2-first-msg", firstCause);
            call.cancel("w2-second-msg", secondCause);
            cancelDone.countDown();
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      canceller.start();
      try {
        call.start(new ClientCall.Listener<SimpleResponse>() {}, new Metadata());
      } finally {
        canceller.join(5000);
      }

      assertThat(cancelledDuringStart.get()).isFalse();
      assertThat(cancelCount.get()).isEqualTo(1);
      assertThat(cancelMsg.get()).isEqualTo("w2-first-msg");
      assertThat(cancelCause.get()).isSameInstanceAs(firstCause);
    }
  }

  @Test
  public void compositeClientCall_interceptCallOrStartThrows_subsequentCancelSafe() {
    UnifiedMatcher<FilterDelegate> skipMatcher = UnifiedMatcher.fromProto(
        matcherFallingThroughTo(skip()), false, false, actionCfg -> FilterDelegate.SKIP);
    CompositeFilterConfig cfg =
        new CompositeFilterConfig(skipMatcher, Matcher.getDefaultInstance());
    ClientBuildContext cCtx =
        ClientBuildContext.forTesting(fakeClock.getScheduledExecutorService());
    ClientInterceptor interceptor;
    try {
      interceptor = CompositeFilter.INSTANCE.buildClientInterceptor(cfg, null, cCtx);
    } finally {
      cCtx.invalidate();
    }

    // 1. next.newCall throws -> subsequent cancel() is a safe no-op.
    RuntimeException newCallBoom = new RuntimeException("newCall boom");
    Channel throwingNewCall = new Channel() {
      @Override
      public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
          MethodDescriptor<ReqT, RespT> methodDescriptor, CallOptions callOptions) {
        throw newCallBoom;
      }

      @Override
      public String authority() {
        return "example.com";
      }
    };
    ClientCall<SimpleRequest, SimpleResponse> call1 = interceptor.interceptCall(
        SimpleServiceGrpc.getUnaryRpcMethod(), CallOptions.DEFAULT, throwingNewCall);
    RuntimeException caught1 = assertThrows(RuntimeException.class,
        () -> call1.start(new ClientCall.Listener<SimpleResponse>() {}, new Metadata()));
    assertThat(caught1).isSameInstanceAs(newCallBoom);
    call1.cancel("after newCall boom", null);

    // 2. realCall.start throws -> subsequent cancel() forwards to realCall.cancel().
    RuntimeException startBoom = new RuntimeException("start boom");
    AtomicReference<String> forwardedCancel = new AtomicReference<>();
    Channel throwingStart = new Channel() {
      @Override
      public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
          MethodDescriptor<ReqT, RespT> methodDescriptor, CallOptions callOptions) {
        return new ClientCall<ReqT, RespT>() {
          @Override
          public void start(Listener<RespT> responseListener, Metadata headers) {
            throw startBoom;
          }

          @Override
          public void request(int numMessages) {}

          @Override
          public void cancel(@Nullable String message, @Nullable Throwable cause) {
            forwardedCancel.set(message);
          }

          @Override
          public void halfClose() {}

          @Override
          public void sendMessage(ReqT message) {}
        };
      }

      @Override
      public String authority() {
        return "example.com";
      }
    };
    ClientCall<SimpleRequest, SimpleResponse> call2 = interceptor.interceptCall(
        SimpleServiceGrpc.getUnaryRpcMethod(), CallOptions.DEFAULT, throwingStart);
    RuntimeException caught2 = assertThrows(RuntimeException.class,
        () -> call2.start(new ClientCall.Listener<SimpleResponse>() {}, new Metadata()));
    assertThat(caught2).isSameInstanceAs(startBoom);
    call2.cancel("after start boom", null);
    assertThat(forwardedCancel.get()).isEqualTo("after start boom");

    // 3. Duplicate cancel() before start() still rejects start() with IllegalStateException.
    ClientCall<SimpleRequest, SimpleResponse> call3 = interceptor.interceptCall(
        SimpleServiceGrpc.getUnaryRpcMethod(), CallOptions.DEFAULT, throwingStart);
    call3.cancel("first", null);
    call3.cancel("second", null);
    assertThrows(IllegalStateException.class,
        () -> call3.start(new ClientCall.Listener<SimpleResponse>() {}, new Metadata()));
  }

  @Test
  public void executeFilterAction_emptyFilterChainIgnoresInvalidTypedConfig_andEmptyChildName() {
    FilterRegistry reg = defaultRegistryWithStateful();
    Any invalidTypedConfig = Any.pack(StringValue.of("not-a-filter"));
    ExecuteFilterAction emptyChainOverInvalidTyped = ExecuteFilterAction.newBuilder()
        .setTypedConfig(child("ignored-invalid", invalidTypedConfig))
        .setFilterChain(FilterChainConfiguration.getDefaultInstance())
        .build();
    CompositeFilterConfig passthrough =
        parseComposite(reg, compositeAnyRunning(executeAction(emptyChainOverInvalidTyped)));
    assertThat(passthrough.directNestedFilterConfigs(false)).isEmpty();
    assertThat(passthrough.directNestedFilterConfigs(true)).isEmpty();

    // Empty child name "" parses cleanly and falls back to typeUrl in error messages.
    Any rbac = denyAllRbac();
    CompositeFilterConfig emptyNameCfg =
        parseComposite(reg, compositeAnyRunning(execute("", rbac)));
    assertThat(emptyNameCfg.directNestedFilterConfigs(false)).isEmpty();
    assertThat(emptyNameCfg.directNestedFilterConfigs(true)).hasSize(1);
    assertThat(emptyNameCfg.directNestedFilterConfigs(true).get(0).name).isEmpty();
    assertThat(emptyNameCfg.directNestedFilterConfigs(true).get(0).filterStateKey())
        .isEqualTo("_" + RbacFilter.TYPE_URL);

    Any badFault = Any.pack(HTTPFault.newBuilder()
        .setAbort(FaultAbort.getDefaultInstance()).build());
    ConfigOrError<CompositeFilterConfig> err = new CompositeFilter.Provider()
        .parseFilterConfig(compositeAnyRunning(execute("", badFault)), parseContext(reg));
    assertThat(err.errorDetail).contains("Failed to parse child filter [" + FaultFilter.TYPE_URL
        + "]:");
  }

  private static final class NullPayloadChildProvider implements Filter.Provider {
    private final String typeUrl;
    final AtomicInteger buildCalls = new AtomicInteger();

    NullPayloadChildProvider(String typeUrl) {
      this.typeUrl = typeUrl;
    }

    @Override
    public String[] typeUrls() {
      return new String[] {typeUrl};
    }

    @Override
    public boolean isClientFilter() {
      return true;
    }

    @Override
    public Filter newInstance(FilterContext context) {
      return new Filter() {
        @Nullable
        @Override
        public ClientInterceptor buildClientInterceptor(
            FilterConfig config, @Nullable FilterConfig overrideConfig,
            ClientBuildContext buildCtx) {
          buildCalls.incrementAndGet();
          buildCtx.requireRequestPayloadAccess();
          buildCtx.requireResponsePayloadAccess();
          return null;
        }
      };
    }

    @Override
    public ConfigOrError<? extends FilterConfig> parseFilterConfig(
        Message rawProtoMessage, FilterConfigParseContext context) {
      return ConfigOrError.fromConfig(() -> typeUrl);
    }

    @Override
    public ConfigOrError<? extends FilterConfig> parseFilterConfigOverride(
        Message rawProtoMessage, FilterConfigParseContext context) {
      return ConfigOrError.fromConfig(() -> typeUrl);
    }
  }
}
