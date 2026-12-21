/*
 * Copyright 2020 The gRPC Authors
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
import static io.grpc.xds.CompositeFilterTestHelpers.child;
import static io.grpc.xds.CompositeFilterTestHelpers.compositeAny;
import static io.grpc.xds.CompositeFilterTestHelpers.compositeAnyRunning;
import static io.grpc.xds.CompositeFilterTestHelpers.execute;
import static io.grpc.xds.CompositeFilterTestHelpers.executeChain;
import static io.grpc.xds.CompositeFilterTestHelpers.executeSampled;
import static io.grpc.xds.CompositeFilterTestHelpers.executeStatefulChain;
import static io.grpc.xds.CompositeFilterTestHelpers.extProcConfig;
import static io.grpc.xds.CompositeFilterTestHelpers.headerMatcher;
import static io.grpc.xds.CompositeFilterTestHelpers.matcherList;
import static io.grpc.xds.CompositeFilterTestHelpers.parseComposite;
import static io.grpc.xds.CompositeFilterTestHelpers.parseCompositeOverride;
import static io.grpc.xds.CompositeFilterTestHelpers.perRouteAnyRunning;
import static io.grpc.xds.CompositeFilterTestHelpers.skip;
import static io.grpc.xds.CompositeFilterTestHelpers.statefulChild;
import static io.grpc.xds.CompositeFilterTestHelpers.stubbedChannelExtProcProvider;
import static io.grpc.xds.CompositeFilterTestHelpers.withSystemProperty;
import static io.grpc.xds.FaultFilter.HEADER_ABORT_GRPC_STATUS_KEY;
import static io.grpc.xds.FaultFilter.HEADER_ABORT_HTTP_STATUS_KEY;
import static io.grpc.xds.FaultFilter.HEADER_ABORT_PERCENTAGE_KEY;
import static io.grpc.xds.FaultFilter.HEADER_DELAY_KEY;
import static io.grpc.xds.FaultFilter.HEADER_DELAY_PERCENTAGE_KEY;
import static org.junit.Assert.assertThrows;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.google.common.base.MoreObjects;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.protobuf.Any;
import com.google.protobuf.Message;
import com.google.protobuf.util.Durations;
import com.google.re2j.Pattern;
import io.envoyproxy.envoy.extensions.filters.http.ext_proc.v3.ProcessingMode;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ChannelConfigurator;
import io.grpc.ChannelLogger;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ClientInterceptors;
import io.grpc.Deadline;
import io.grpc.InsecureChannelCredentials;
import io.grpc.InternalConfigSelector;
import io.grpc.InternalConfigSelector.Result;
import io.grpc.LoadBalancer.PickDetailsConsumer;
import io.grpc.LoadBalancer.PickSubchannelArgs;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.MethodDescriptor.MethodType;
import io.grpc.MetricRecorder;
import io.grpc.NameResolver;
import io.grpc.NameResolver.ConfigOrError;
import io.grpc.NameResolver.ResolutionResult;
import io.grpc.NameResolver.ServiceConfigParser;
import io.grpc.NoopClientCall;
import io.grpc.NoopClientCall.NoopClientCallListener;
import io.grpc.ProxyDetector;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.Status.Code;
import io.grpc.StatusOr;
import io.grpc.SynchronizationContext;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.internal.AutoConfiguredLoadBalancerFactory;
import io.grpc.internal.FakeClock;
import io.grpc.internal.GrpcUtil;
import io.grpc.internal.JsonParser;
import io.grpc.internal.JsonUtil;
import io.grpc.internal.ObjectPool;
import io.grpc.internal.PickSubchannelArgsImpl;
import io.grpc.internal.ScParser;
import io.grpc.stub.ClientCalls;
import io.grpc.testing.GrpcCleanupRule;
import io.grpc.testing.TestMethodDescriptors;
import io.grpc.xds.ClusterSpecifierPlugin.NamedPluginConfig;
import io.grpc.xds.CompositeFilter.CompositeFilterConfig;
import io.grpc.xds.CompositeFilterTestHelpers.PropertyScope;
import io.grpc.xds.FaultConfig.FaultAbort;
import io.grpc.xds.FaultConfig.FaultDelay;
import io.grpc.xds.Filter.ClientBuildContext;
import io.grpc.xds.Filter.FilterConfig;
import io.grpc.xds.Filter.FilterConfigParseContext;
import io.grpc.xds.Filter.FilterContext;
import io.grpc.xds.Filter.NamedFilterConfig;
import io.grpc.xds.RouteLookupServiceClusterSpecifierPlugin.RlsPluginConfig;
import io.grpc.xds.VirtualHost.Route;
import io.grpc.xds.VirtualHost.Route.RouteAction;
import io.grpc.xds.VirtualHost.Route.RouteAction.ClusterWeight;
import io.grpc.xds.VirtualHost.Route.RouteAction.HashPolicy;
import io.grpc.xds.VirtualHost.Route.RouteAction.RetryPolicy;
import io.grpc.xds.VirtualHost.Route.RouteMatch;
import io.grpc.xds.VirtualHost.Route.RouteMatch.PathMatcher;
import io.grpc.xds.XdsClusterResource.CdsUpdate;
import io.grpc.xds.XdsEndpointResource.EdsUpdate;
import io.grpc.xds.XdsListenerResource.LdsUpdate;
import io.grpc.xds.XdsRouteConfigureResource.RdsUpdate;
import io.grpc.xds.client.Bootstrapper.AuthorityInfo;
import io.grpc.xds.client.Bootstrapper.BootstrapInfo;
import io.grpc.xds.client.Bootstrapper.ServerInfo;
import io.grpc.xds.client.EnvoyProtoData.Node;
import io.grpc.xds.client.XdsClient;
import io.grpc.xds.client.XdsResourceType;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import javax.annotation.Nullable;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnit;
import org.mockito.junit.MockitoRule;

/** Unit tests for {@link XdsNameResolver}. */
// TODO(chengyuanzhang): should do tests with ManagedChannelImpl.
@RunWith(JUnit4.class)
public class XdsNameResolverTest {
  private static final String AUTHORITY = "foo.googleapis.com:80";
  private static final String RDS_RESOURCE_NAME = "route-configuration.googleapis.com";
  private static final String FAULT_FILTER_INSTANCE_NAME = "envoy.fault";
  private static final String ROUTER_FILTER_INSTANCE_NAME = "envoy.router";
  private static final FaultFilter.Provider FAULT_FILTER_PROVIDER = new FaultFilter.Provider();
  private static final RouterFilter.Provider ROUTER_FILTER_PROVIDER = new RouterFilter.Provider();

  // Readability: makes it simpler to distinguish resource parameters.
  private static final ImmutableMap<String, FilterConfig> NO_FILTER_OVERRIDES = ImmutableMap.of();
  private static final ImmutableList<HashPolicy> NO_HASH_POLICIES = ImmutableList.of();

  // Stateful instance filter names.
  private static final String STATEFUL_1 = "test.stateful.filter.1";
  private static final String STATEFUL_2 = "test.stateful.filter.2";

  @Rule
  public final GrpcCleanupRule grpcCleanup = new GrpcCleanupRule();
  @Rule
  public final MockitoRule mocks = MockitoJUnit.rule();
  private final SynchronizationContext syncContext = new SynchronizationContext(
      new Thread.UncaughtExceptionHandler() {
        @Override
        public void uncaughtException(Thread t, Throwable e) {
          throw new AssertionError(e);
        }
      });
  private final FakeClock fakeClock = new FakeClock();
  private final ScheduledExecutorService scheduler = fakeClock.getScheduledExecutorService();
  private final ServiceConfigParser serviceConfigParser = new ServiceConfigParser() {
    @Override
    public ConfigOrError parseServiceConfig(Map<String, ?> rawServiceConfig) {
      return ConfigOrError.fromConfig(rawServiceConfig);
    }
  };
  private final FakeXdsClientPoolFactory xdsClientPoolFactory = new FakeXdsClientPoolFactory();
  private final String cluster1 = "cluster-foo.googleapis.com";
  private final String cluster2 = "cluster-bar.googleapis.com";
  private final CallInfo call1 = new CallInfo("HelloService", "hi");
  private final CallInfo call2 = new CallInfo("GreetService", "bye");
  private final TestChannel channel = new TestChannel();
  private final MetricRecorder metricRecorder = new MetricRecorder() {};
  private final Map<String, ?> rawBootstrap = ImmutableMap.of(
      "xds_servers", ImmutableList.of(
          ImmutableMap.of(
              "server_uri", "td.googleapis.com",
              "channel_creds", ImmutableList.of(
                  ImmutableMap.of(
                      "type", "insecure")))
      ));

  private BootstrapInfo bootstrapInfo = BootstrapInfo.builder()
      .servers(ImmutableList.of(ServerInfo.create(
          "td.googleapis.com", InsecureChannelCredentials.create())))
      .node(Node.newBuilder().build())
      .build();
  private String expectedLdsResourceName = AUTHORITY;

  @Mock
  private ThreadSafeRandom mockRandom;
  @Mock
  private NameResolver.Listener2 mockListener;
  @Captor
  private ArgumentCaptor<ResolutionResult> resolutionResultCaptor;
  @Captor
  ArgumentCaptor<Status> errorCaptor;
  private XdsNameResolver resolver;
  private TestCall<?, ?> testCall;
  private boolean originalEnableTimeout;
  private String targetUri = AUTHORITY;
  private final NameResolver.Args nameResolverArgs = NameResolver.Args.newBuilder()
      .setDefaultPort(8080)
      .setProxyDetector(GrpcUtil.DEFAULT_PROXY_DETECTOR)
      .setSynchronizationContext(syncContext)
      .setServiceConfigParser(mock(NameResolver.ServiceConfigParser.class))
      .setChannelLogger(mock(ChannelLogger.class))
      .setScheduledExecutorService(fakeClock.getScheduledExecutorService())
      .build();


  @Before
  public void setUp() {
    lenient().doReturn(Status.OK).when(mockListener).onResult2(any());

    originalEnableTimeout = XdsNameResolver.enableTimeout;
    XdsNameResolver.enableTimeout = true;

    // Replace FaultFilter.Provider with the one returning FaultFilter injected with mockRandom.
    Filter.Provider faultFilterProvider =
        mock(Filter.Provider.class, delegatesTo(FAULT_FILTER_PROVIDER));
    // Lenient: suppress [MockitoHint] Unused warning, only used in resolved_fault* tests.
    lenient()
        .doReturn(new FaultFilter(mockRandom, new AtomicLong()))
        .when(faultFilterProvider).newInstance(any(FilterContext.class));

    FilterRegistry filterRegistry = FilterRegistry.newRegistry().register(
        ROUTER_FILTER_PROVIDER,
        faultFilterProvider);

    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null,
        serviceConfigParser, syncContext, scheduler,
        xdsClientPoolFactory, mockRandom, filterRegistry, rawBootstrap, metricRecorder,
        nameResolverArgs);
  }

  @After
  public void tearDown() {
    XdsNameResolver.enableTimeout = originalEnableTimeout;
    if (resolver == null) {
      // Allow tests to test shutdown.
      return;
    }
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    resolver.shutdown();
    if (xdsClient != null) {
      assertThat(xdsClient.ldsWatcher).isNull();
      assertThat(xdsClient.rdsWatchers).isEmpty();
    }
  }

  @Test
  public void resolving_failToCreateXdsClientPool() {
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null,
        serviceConfigParser, syncContext, scheduler,
        xdsClientPoolFactory, mockRandom, FilterRegistry.getDefaultRegistry(),
        Collections.emptyMap(), metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    verify(mockListener).onError(errorCaptor.capture());
    Status error = errorCaptor.getValue();
    assertThat(error.getCode()).isEqualTo(Code.UNAVAILABLE);
    assertThat(error.getDescription()).isEqualTo("Failed to initialize xDS");
    assertThat(error.getCause()).hasMessageThat().contains("Invalid bootstrap");
  }

  @Test
  public void resolving_withTargetAuthorityNotFound() {
    resolver = new XdsNameResolver(targetUri,
        "notfound.google.com", AUTHORITY, null, serviceConfigParser, syncContext, scheduler,
        xdsClientPoolFactory, mockRandom, FilterRegistry.getDefaultRegistry(), rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    verify(mockListener).onError(errorCaptor.capture());
    Status error = errorCaptor.getValue();
    assertThat(error.getCode()).isEqualTo(Code.INVALID_ARGUMENT);
    assertThat(error.getDescription()).isEqualTo(
        "invalid target URI: target authority not found in the bootstrap");
  }

  @Test
  public void resolving_noTargetAuthority_templateWithoutXdstp() {
    bootstrapInfo = BootstrapInfo.builder()
        .servers(ImmutableList.of(ServerInfo.create(
            "td.googleapis.com", InsecureChannelCredentials.create())))
        .node(Node.newBuilder().build())
        .clientDefaultListenerResourceNameTemplate("%s/id=1")
        .build();
    String serviceAuthority = "[::FFFF:129.144.52.38]:80";
    expectedLdsResourceName = "[::FFFF:129.144.52.38]:80/id=1";
    resolver = new XdsNameResolver(
        targetUri, null, serviceAuthority, null, serviceConfigParser, syncContext,
        scheduler, xdsClientPoolFactory,
        mockRandom, FilterRegistry.getDefaultRegistry(), rawBootstrap, metricRecorder,
        nameResolverArgs);
    resolver.start(mockListener);
    verify(mockListener, never()).onError(any(Status.class));
  }

  @Test
  public void resolving_emptyTargetAuthority_templateWithXdstp() {
    bootstrapInfo =
        BootstrapInfo.builder()
            .servers(
                ImmutableList.of(
                    ServerInfo.create("td.googleapis.com", InsecureChannelCredentials.create())))
            .node(Node.newBuilder().build())
            .clientDefaultListenerResourceNameTemplate(
                "xdstp://xds.authority.com/envoy.config.listener.v3.Listener/%s?id=1")
            .build();
    String serviceAuthority = "[::FFFF:129.144.52.38]:80";
    expectedLdsResourceName =
        "xdstp://xds.authority.com/envoy.config.listener.v3.Listener/"
            + "%5B::FFFF:129.144.52.38%5D:80?id=1";
    resolver =
        new XdsNameResolver(
            "xds:///foo.googleapis.com",
            "",
            serviceAuthority,
            null,
            serviceConfigParser,
            syncContext,
            scheduler,
            xdsClientPoolFactory,
            mockRandom,
            FilterRegistry.getDefaultRegistry(),
            rawBootstrap,
            metricRecorder,
            nameResolverArgs);
    resolver.start(mockListener);
    verify(mockListener, never()).onError(any(Status.class));
  }

  @Test
  public void resolving_noTargetAuthority_templateWithXdstp() {
    bootstrapInfo = BootstrapInfo.builder()
        .servers(ImmutableList.of(ServerInfo.create(
            "td.googleapis.com", InsecureChannelCredentials.create())))
        .node(Node.newBuilder().build())
        .clientDefaultListenerResourceNameTemplate(
            "xdstp://xds.authority.com/envoy.config.listener.v3.Listener/%s?id=1")
        .build();
    String serviceAuthority = "[::FFFF:129.144.52.38]:80";
    expectedLdsResourceName =
        "xdstp://xds.authority.com/envoy.config.listener.v3.Listener/"
            + "%5B::FFFF:129.144.52.38%5D:80?id=1";
    resolver = new XdsNameResolver(
        targetUri, null, serviceAuthority, null, serviceConfigParser, syncContext, scheduler,
        xdsClientPoolFactory, mockRandom, FilterRegistry.getDefaultRegistry(), rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    verify(mockListener, never()).onError(any(Status.class));
  }

  @Test
  public void resolving_noTargetAuthority_xdstpWithMultipleSlashes() {
    bootstrapInfo = BootstrapInfo.builder()
        .servers(ImmutableList.of(ServerInfo.create(
            "td.googleapis.com", InsecureChannelCredentials.create())))
        .node(Node.newBuilder().build())
        .clientDefaultListenerResourceNameTemplate(
            "xdstp://xds.authority.com/envoy.config.listener.v3.Listener/%s?id=1")
        .build();
    String serviceAuthority = "path/to/service";
    expectedLdsResourceName =
        "xdstp://xds.authority.com/envoy.config.listener.v3.Listener/"
            + "path/to/service?id=1";
    resolver = new XdsNameResolver(
        targetUri, null, serviceAuthority, null, serviceConfigParser, syncContext, scheduler,
        xdsClientPoolFactory, mockRandom, FilterRegistry.getDefaultRegistry(), rawBootstrap,
        metricRecorder, nameResolverArgs);


    // The Service Authority must be URL encoded, but unlike the LDS resource name.
    assertThat(resolver.getServiceAuthority()).isEqualTo("path%2Fto%2Fservice");

    resolver.start(mockListener);
    verify(mockListener, never()).onError(any(Status.class));
  }

  @Test
  public void resolving_targetAuthorityInAuthoritiesMap() {
    String targetAuthority = "xds.authority.com";
    String serviceAuthority = "[::FFFF:129.144.52.38]:80";
    bootstrapInfo = BootstrapInfo.builder()
        .servers(ImmutableList.of(ServerInfo.create(
            "td.googleapis.com", InsecureChannelCredentials.create(), true, true, false, false)))
        .node(Node.newBuilder().build())
        .authorities(
            ImmutableMap.of(targetAuthority, AuthorityInfo.create(
                "xdstp://" + targetAuthority + "/envoy.config.listener.v3.Listener/%s?foo=1&bar=2",
                ImmutableList.of(ServerInfo.create(
                    "td.googleapis.com", InsecureChannelCredentials.create(),
                    true, true, false, false)))))
        .build();
    expectedLdsResourceName = "xdstp://xds.authority.com/envoy.config.listener.v3.Listener/"
        + "%5B::FFFF:129.144.52.38%5D:80?bar=2&foo=1"; // query param canonified
    resolver = new XdsNameResolver(targetUri,
        "xds.authority.com", serviceAuthority, null, serviceConfigParser, syncContext, scheduler,
        xdsClientPoolFactory, mockRandom, FilterRegistry.getDefaultRegistry(), rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    verify(mockListener, never()).onError(any(Status.class));
  }

  @Test
  public void resolving_ldsResourceNotFound() { // hi
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsResourceNotFound();
    assertEmptyResolutionResult(expectedLdsResourceName);
  }

  @SuppressWarnings("unchecked")
  @Test
  public void resolving_ldsResourceUpdateRdsName() {
    Route route1 = Route.forAction(RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
        RouteAction.forCluster(
            cluster1, Collections.emptyList(), TimeUnit.SECONDS.toNanos(15L), null, false),
        ImmutableMap.of());
    Route route2 = Route.forAction(RouteMatch.withPathExactOnly(call2.getFullMethodNameForPath()),
        RouteAction.forCluster(
            cluster2, Collections.emptyList(), TimeUnit.SECONDS.toNanos(20L), null, false),
        ImmutableMap.of());
    bootstrapInfo = BootstrapInfo.builder()
        .servers(ImmutableList.of(ServerInfo.create(
            "td.googleapis.com", InsecureChannelCredentials.create())))
        .clientDefaultListenerResourceNameTemplate("test-%s")
        .node(Node.newBuilder().build())
        .build();
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null,
        serviceConfigParser, syncContext, scheduler,
        xdsClientPoolFactory, mockRandom, FilterRegistry.getDefaultRegistry(), rawBootstrap,
        metricRecorder, nameResolverArgs);
    // use different ldsResourceName and service authority. The virtualhost lookup should use
    // service authority.
    expectedLdsResourceName = "test-" + expectedLdsResourceName;

    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdateForRdsName(RDS_RESOURCE_NAME);
    assertThat(xdsClient.rdsWatchers.keySet()).containsExactly(RDS_RESOURCE_NAME);
    VirtualHost virtualHost =
        VirtualHost.create("virtualhost", Collections.singletonList(AUTHORITY),
            Collections.singletonList(route1),
            ImmutableMap.of());
    xdsClient.deliverRdsUpdate(RDS_RESOURCE_NAME, Collections.singletonList(virtualHost));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    assertServiceConfigForLoadBalancingConfig(
        Collections.singletonList(cluster1),
        (Map<String, ?>) resolutionResultCaptor.getValue().getServiceConfig().getConfig());

    reset(mockListener);
    when(mockListener.onResult2(any())).thenReturn(Status.OK);
    ArgumentCaptor<ResolutionResult> resultCaptor =
        ArgumentCaptor.forClass(ResolutionResult.class);
    String alternativeRdsResource = "route-configuration-alter.googleapis.com";
    xdsClient.deliverLdsUpdateForRdsName(alternativeRdsResource);
    assertThat(xdsClient.rdsWatchers.keySet()).contains(alternativeRdsResource);
    virtualHost =
        VirtualHost.create("virtualhost-alter", Collections.singletonList(AUTHORITY),
            Collections.singletonList(route2),
            ImmutableMap.of());
    xdsClient.deliverRdsUpdate(alternativeRdsResource, Collections.singletonList(virtualHost));
    createAndDeliverClusterUpdates(xdsClient, cluster2);
    assertThat(xdsClient.rdsWatchers.keySet()).containsExactly(alternativeRdsResource);
    // Two new service config updates triggered:
    //  - with load balancing config being able to select cluster1 and cluster2
    //  - with load balancing config being able to select cluster2 only
    verify(mockListener, times(3)).onResult2(resultCaptor.capture());
    assertServiceConfigForLoadBalancingConfig(
        Arrays.asList(cluster1, cluster2),
        (Map<String, ?>) resultCaptor.getAllValues().get(0).getServiceConfig().getConfig());
    assertServiceConfigForLoadBalancingConfig(
        Collections.singletonList(cluster2),
        (Map<String, ?>) resultCaptor.getValue().getServiceConfig().getConfig());
  }

  @Test
  public void resolving_rdsResourceNotFound() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdateForRdsName(RDS_RESOURCE_NAME);
    xdsClient.deliverRdsResourceNotFound(RDS_RESOURCE_NAME);
    assertEmptyResolutionResult(RDS_RESOURCE_NAME);
  }

  @SuppressWarnings("unchecked")
  @Test
  public void resolving_ldsResourceRevokedAndAddedBack() {
    Route route = Route.forAction(RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
        RouteAction.forCluster(
            cluster1, Collections.emptyList(), TimeUnit.SECONDS.toNanos(15L), null, false),
        ImmutableMap.of());

    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdateForRdsName(RDS_RESOURCE_NAME);
    assertThat(xdsClient.rdsWatchers.keySet()).containsExactly(RDS_RESOURCE_NAME);
    VirtualHost virtualHost =
        VirtualHost.create("virtualhost", Collections.singletonList(AUTHORITY),
            Collections.singletonList(route),
            ImmutableMap.of());
    xdsClient.deliverRdsUpdate(RDS_RESOURCE_NAME, Collections.singletonList(virtualHost));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    assertServiceConfigForLoadBalancingConfig(
        Collections.singletonList(cluster1),
        (Map<String, ?>) resolutionResultCaptor.getValue().getServiceConfig().getConfig());

    reset(mockListener);
    when(mockListener.onResult2(any())).thenReturn(Status.OK);
    xdsClient.deliverLdsResourceNotFound();  // revoke LDS resource
    assertThat(xdsClient.rdsWatchers.keySet()).isEmpty();  // stop subscribing to stale RDS resource
    assertEmptyResolutionResult(expectedLdsResourceName);

    reset(mockListener);
    when(mockListener.onResult2(any())).thenReturn(Status.OK);
    xdsClient.deliverLdsUpdateForRdsName(RDS_RESOURCE_NAME);
    // No name resolution result until new RDS resource update is received. Do not use stale config
    verifyNoInteractions(mockListener);
    assertThat(xdsClient.rdsWatchers.keySet()).containsExactly(RDS_RESOURCE_NAME);
    xdsClient.deliverRdsUpdate(RDS_RESOURCE_NAME, Collections.singletonList(virtualHost));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    assertServiceConfigForLoadBalancingConfig(
        Collections.singletonList(cluster1),
        (Map<String, ?>) resolutionResultCaptor.getValue().getServiceConfig().getConfig());
  }

  @SuppressWarnings("unchecked")
  @Test
  public void resolving_rdsResourceRevokedAndAddedBack() {
    Route route = Route.forAction(RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
        RouteAction.forCluster(
            cluster1, Collections.emptyList(), TimeUnit.SECONDS.toNanos(15L), null, false),
        ImmutableMap.of());

    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdateForRdsName(RDS_RESOURCE_NAME);
    assertThat(xdsClient.rdsWatchers.keySet()).containsExactly(RDS_RESOURCE_NAME);
    VirtualHost virtualHost =
        VirtualHost.create("virtualhost", Collections.singletonList(AUTHORITY),
            Collections.singletonList(route),
            ImmutableMap.of());
    xdsClient.deliverRdsUpdate(RDS_RESOURCE_NAME, Collections.singletonList(virtualHost));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    assertServiceConfigForLoadBalancingConfig(
        Collections.singletonList(cluster1),
        (Map<String, ?>) resolutionResultCaptor.getValue().getServiceConfig().getConfig());

    reset(mockListener);
    when(mockListener.onResult2(any())).thenReturn(Status.OK);
    xdsClient.deliverRdsResourceNotFound(RDS_RESOURCE_NAME);  // revoke RDS resource
    assertEmptyResolutionResult(RDS_RESOURCE_NAME);

    // Simulate management server adds back the previously used RDS resource.
    reset(mockListener);
    when(mockListener.onResult2(any())).thenReturn(Status.OK);
    xdsClient.deliverRdsUpdate(RDS_RESOURCE_NAME, Collections.singletonList(virtualHost));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    assertServiceConfigForLoadBalancingConfig(
        Collections.singletonList(cluster1),
        (Map<String, ?>) resolutionResultCaptor.getValue().getServiceConfig().getConfig());
  }

  @Test
  public void resolving_encounterErrorLdsWatcherOnly() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverError(Status.UNAVAILABLE.withDescription("server unreachable"));
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    InternalConfigSelector configSelector = resolutionResultCaptor.getValue()
        .getAttributes().get(InternalConfigSelector.KEY);
    Result selectResult = configSelector.selectConfig(
        newPickSubchannelArgs(call1.methodDescriptor, new Metadata(), CallOptions.DEFAULT));
    Status error = selectResult.getStatus();
    assertThat(error.getCode()).isEqualTo(Code.UNAVAILABLE);
    assertThat(error.getDescription()).contains(AUTHORITY);
    assertThat(error.getDescription()).contains("server unreachable");
  }

  @Test
  public void resolving_translateErrorLds() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverError(Status.NOT_FOUND.withDescription("server unreachable"));
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    InternalConfigSelector configSelector = resolutionResultCaptor.getValue()
        .getAttributes().get(InternalConfigSelector.KEY);
    Result selectResult = configSelector.selectConfig(
        newPickSubchannelArgs(call1.methodDescriptor, new Metadata(), CallOptions.DEFAULT));
    Status error = selectResult.getStatus();
    assertThat(error.getCode()).isEqualTo(Code.UNAVAILABLE);
    assertThat(error.getDescription()).contains(AUTHORITY);
    assertThat(error.getDescription()).contains("server unreachable");
    assertThat(error.getCause()).isNull();
  }

  @Test
  public void resolving_encounterErrorLdsAndRdsWatchers() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdateForRdsName(RDS_RESOURCE_NAME);
    xdsClient.deliverError(Status.UNAVAILABLE.withDescription("server unreachable"));
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    InternalConfigSelector configSelector = resolutionResultCaptor.getValue()
        .getAttributes().get(InternalConfigSelector.KEY);
    Result selectResult = configSelector.selectConfig(
        newPickSubchannelArgs(call1.methodDescriptor, new Metadata(), CallOptions.DEFAULT));
    Status error = selectResult.getStatus();
    assertThat(error.getCode()).isEqualTo(Code.UNAVAILABLE);
    // XdsDepManager.buildUpdate doesn't allow this
    // assertThat(error.getDescription()).contains(RDS_RESOURCE_NAME);
    assertThat(error.getDescription()).contains(expectedLdsResourceName);
    assertThat(error.getDescription()).contains("server unreachable");
  }

  @SuppressWarnings("unchecked")
  @Test
  public void resolving_matchingVirtualHostNotFound_matchingOverrideAuthority() {
    Route route = Route.forAction(RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
        RouteAction.forCluster(
            cluster1, Collections.emptyList(), TimeUnit.SECONDS.toNanos(15L), null, false),
        ImmutableMap.of());
    VirtualHost virtualHost =
        VirtualHost.create("virtualhost", Collections.singletonList("random"),
            Collections.singletonList(route),
            ImmutableMap.of());

    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, "random",
        serviceConfigParser, syncContext, scheduler,
        xdsClientPoolFactory, mockRandom, FilterRegistry.getDefaultRegistry(), rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdate(0L, Arrays.asList(virtualHost));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    assertServiceConfigForLoadBalancingConfig(
        Collections.singletonList(cluster1),
        (Map<String, ?>) resolutionResultCaptor.getValue().getServiceConfig().getConfig());
  }

  @Test
  public void resolving_matchingVirtualHostNotFound_notMatchingOverrideAuthority() {
    Route route = Route.forAction(RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
        RouteAction.forCluster(
            cluster1, Collections.emptyList(), TimeUnit.SECONDS.toNanos(15L), null, false),
        ImmutableMap.of());
    VirtualHost virtualHost =
        VirtualHost.create("virtualhost", Collections.singletonList(AUTHORITY),
            Collections.singletonList(route),
            ImmutableMap.of());

    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, "random",
        serviceConfigParser, syncContext, scheduler,
        xdsClientPoolFactory, mockRandom, FilterRegistry.getDefaultRegistry(), rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdateOnly(0L, Arrays.asList(virtualHost));
    fakeClock.forwardTime(15, TimeUnit.SECONDS);
    assertEmptyResolutionResult("random");
  }

  @Test
  public void resolving_matchingVirtualHostNotFoundForOverrideAuthority() {
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, AUTHORITY,
        serviceConfigParser, syncContext, scheduler,
        xdsClientPoolFactory, mockRandom, FilterRegistry.getDefaultRegistry(), rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdate(0L, buildUnmatchedVirtualHosts());
    assertEmptyResolutionResult(expectedLdsResourceName);
  }

  @Test
  public void resolving_matchingVirtualHostNotFoundInLdsResource() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdate(0L, buildUnmatchedVirtualHosts());
    assertEmptyResolutionResult(expectedLdsResourceName);
  }

  @Test
  public void resolving_matchingVirtualHostNotFoundInRdsResource() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdateForRdsName(RDS_RESOURCE_NAME);
    xdsClient.deliverRdsUpdate(RDS_RESOURCE_NAME, buildUnmatchedVirtualHosts());
    assertEmptyResolutionResult(expectedLdsResourceName);
  }

  private List<VirtualHost> buildUnmatchedVirtualHosts() {
    Route route1 = Route.forAction(RouteMatch.withPathExactOnly(call2.getFullMethodNameForPath()),
        RouteAction.forCluster(
            cluster2, Collections.emptyList(), TimeUnit.SECONDS.toNanos(15L), null, false),
        ImmutableMap.of());
    Route route2 = Route.forAction(RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
        RouteAction.forCluster(
            cluster1, Collections.emptyList(), TimeUnit.SECONDS.toNanos(15L), null, false),
        ImmutableMap.of());
    return Arrays.asList(
        VirtualHost.create("virtualhost-foo", Collections.singletonList("hello.googleapis.com"),
            Collections.singletonList(route1),
            ImmutableMap.of()),
        VirtualHost.create("virtualhost-bar", Collections.singletonList("hi.googleapis.com"),
            Collections.singletonList(route2),
            ImmutableMap.of()));
  }

  @Test
  public void resolved_noTimeout() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    Route route = Route.forAction(RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
        RouteAction.forCluster(
            cluster1, Collections.emptyList(), null, null, false), // per-route timeout unset
        ImmutableMap.of());
    VirtualHost virtualHost = VirtualHost.create("does not matter",
        Collections.singletonList(AUTHORITY), Collections.singletonList(route),
        ImmutableMap.of());
    xdsClient.deliverLdsUpdate(0L, Collections.singletonList(virtualHost));
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    InternalConfigSelector configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    assertCallSelectClusterResult(call1, configSelector, cluster1, null);
  }

  @Test
  public void resolved_fallbackToHttpMaxStreamDurationAsTimeout() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    Route route = Route.forAction(RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
        RouteAction.forCluster(
            cluster1, Collections.emptyList(), null, null, false), // per-route timeout unset
        ImmutableMap.of());
    VirtualHost virtualHost = VirtualHost.create("does not matter",
        Collections.singletonList(AUTHORITY), Collections.singletonList(route),
        ImmutableMap.of());
    xdsClient.deliverLdsUpdate(TimeUnit.SECONDS.toNanos(5L),
        Collections.singletonList(virtualHost));
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    InternalConfigSelector configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    assertCallSelectClusterResult(call1, configSelector, cluster1, 5.0);
  }

  @Test
  public void retryPolicyInPerMethodConfigGeneratedByResolverIsValid() {
    ServiceConfigParser realParser = new ScParser(
        true, 5, 5, new AutoConfiguredLoadBalancerFactory("pick-first"));
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, realParser, syncContext,
        scheduler, xdsClientPoolFactory, mockRandom, FilterRegistry.getDefaultRegistry(),
        rawBootstrap, metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    RetryPolicy retryPolicy = RetryPolicy.create(
        4, ImmutableList.of(Code.UNAVAILABLE), Durations.fromMillis(100),
        Durations.fromMillis(200), null);
    xdsClient.deliverLdsUpdate(
        Collections.singletonList(
            Route.forAction(
                RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
                RouteAction.forCluster(
                    cluster1,
                    Collections.emptyList(),
                    null,
                    retryPolicy,
                    false),
                ImmutableMap.of())));
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    InternalConfigSelector configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    Result selectResult = configSelector.selectConfig(
        newPickSubchannelArgs(call1.methodDescriptor, new Metadata(), CallOptions.DEFAULT));
    Object config = selectResult.getConfig();

    // Purely validating the data (io.grpc.internal.RetryPolicy).
    // However, there's no public accessor methods the data object.
    assertThat(config.getClass().getName())
        .isEqualTo("io.grpc.internal.ManagedChannelServiceConfig");
    assertThat(config.toString()).contains(
        MoreObjects.toStringHelper("RetryPolicy")
            .add("maxAttempts", 4)
            .add("initialBackoffNanos", TimeUnit.MILLISECONDS.toNanos(100))
            .add("maxBackoffNanos", TimeUnit.MILLISECONDS.toNanos(200))
            .add("backoffMultiplier", 2D)
            .add("perAttemptRecvTimeoutNanos", null)
            .add("retryableStatusCodes", ImmutableList.of(Code.UNAVAILABLE))
            .toString());
  }

  @Test
  public void resolved_simpleCallSucceeds() {
    InternalConfigSelector configSelector = resolveToClusters();
    assertCallSelectClusterResult(call1, configSelector, cluster1, 15.0);
    testCall.deliverResponseHeaders();
    verifyNoMoreInteractions(mockListener);
  }

  @Test
  public void resolved_configReused() {
    InternalConfigSelector selector = resolveToClusters();
    Result first = selector.selectConfig(
        newPickSubchannelArgs(call1.methodDescriptor, new Metadata(), CallOptions.DEFAULT));
    Result second = selector.selectConfig(
        newPickSubchannelArgs(call1.methodDescriptor, new Metadata(), CallOptions.DEFAULT));
    assertThat(first.getStatus().isOk()).isTrue();
    assertThat(second.getStatus().isOk()).isTrue();
    assertThat(second.getConfig()).isSameInstanceAs(first.getConfig());
  }

  @Test
  public void resolved_simpleCallFailedToRoute_noMatchingRoute() {
    InternalConfigSelector configSelector = resolveToClusters();
    CallInfo call = new CallInfo("FooService", "barMethod");
    Result selectResult = configSelector.selectConfig(
        newPickSubchannelArgs(call.methodDescriptor, new Metadata(), CallOptions.DEFAULT));
    Status status = selectResult.getStatus();
    assertThat(status.isOk()).isFalse();
    assertThat(status.getCode()).isEqualTo(Code.UNAVAILABLE);
    assertThat(status.getDescription()).isEqualTo("Could not find xDS route matching RPC");
    verifyNoMoreInteractions(mockListener);
  }

  @SuppressWarnings("unchecked")
  @Test
  public void resolved_simpleCallFailedToRoute_routeWithNonForwardingAction() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdate(
        Arrays.asList(
            Route.forNonForwardingAction(
                RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
                ImmutableMap.of()),
            Route.forAction(
                RouteMatch.withPathExactOnly(call2.getFullMethodNameForPath()),
                RouteAction.forCluster(cluster2, Collections.emptyList(),
                    TimeUnit.SECONDS.toNanos(15L), null, false),
                ImmutableMap.of())));
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    assertThat(result.getAddressesOrError().getValue()).isEmpty();
    assertServiceConfigForLoadBalancingConfig(
        Collections.singletonList(cluster2),
        (Map<String, ?>) result.getServiceConfig().getConfig());
    assertThat(result.getAttributes().get(XdsAttributes.XDS_CLIENT)).isNotNull();
    assertThat(result.getAttributes().get(XdsAttributes.CALL_COUNTER_PROVIDER)).isNotNull();
    InternalConfigSelector configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    // Simulates making a call1 RPC.
    Result selectResult = configSelector.selectConfig(
        newPickSubchannelArgs(call1.methodDescriptor, new Metadata(), CallOptions.DEFAULT));
    Status status = selectResult.getStatus();
    assertThat(status.isOk()).isFalse();
    assertThat(status.getCode()).isEqualTo(Code.UNAVAILABLE);
    assertThat(status.getDescription())
        .isEqualTo("Could not route RPC to Route with non-forwarding action");
    verifyNoMoreInteractions(mockListener);
  }

  @Test
  public void resolved_rpcHashingByHeader_withoutSubstitution() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdate(
        Collections.singletonList(
            Route.forAction(
                RouteMatch.withPathExactOnly(
                    "/" + TestMethodDescriptors.voidMethod().getFullMethodName()),
                RouteAction.forCluster(
                    cluster1,
                    Collections.singletonList(
                        HashPolicy.forHeader(false, "custom-key", null, null)),
                    null,
                    null,
                    false),
                ImmutableMap.of())));
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    InternalConfigSelector configSelector =
        resolutionResultCaptor.getValue().getAttributes().get(InternalConfigSelector.KEY);

    // First call, with header "custom-key": "custom-value".
    startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        ImmutableMap.of("custom-key", "custom-value"), CallOptions.DEFAULT);
    long hash1 = testCall.callOptions.getOption(XdsNameResolver.RPC_HASH_KEY);

    // Second call, with header "custom-key": "custom-val".
    startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        ImmutableMap.of("custom-key", "custom-val"),
        CallOptions.DEFAULT);
    long hash2 = testCall.callOptions.getOption(XdsNameResolver.RPC_HASH_KEY);

    assertThat(hash2).isNotEqualTo(hash1);
  }

  @Test
  public void resolved_rpcHashingByHeader_withSubstitution() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdate(
        Collections.singletonList(
            Route.forAction(
                RouteMatch.withPathExactOnly(
                    "/" + TestMethodDescriptors.voidMethod().getFullMethodName()),
                RouteAction.forCluster(
                    cluster1,
                    Collections.singletonList(
                        HashPolicy.forHeader(false, "custom-key", Pattern.compile("value"),
                            "val")),
                    null,
                    null,
                    false),
                ImmutableMap.of())));
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    InternalConfigSelector configSelector =
        resolutionResultCaptor.getValue().getAttributes().get(InternalConfigSelector.KEY);

    // First call, with header "custom-key": "custom-value".
    startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        ImmutableMap.of("custom-key", "custom-value"), CallOptions.DEFAULT);
    long hash1 = testCall.callOptions.getOption(XdsNameResolver.RPC_HASH_KEY);

    // Second call, with header "custom-key": "custom-val", "another-key": "another-value".
    startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        ImmutableMap.of("custom-key", "custom-val", "another-key", "another-value"),
        CallOptions.DEFAULT);
    long hash2 = testCall.callOptions.getOption(XdsNameResolver.RPC_HASH_KEY);

    // Third call, with header "custom-key": "value".
    startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        ImmutableMap.of("custom-key", "value"), CallOptions.DEFAULT);
    long hash3 = testCall.callOptions.getOption(XdsNameResolver.RPC_HASH_KEY);

    assertThat(hash2).isEqualTo(hash1);
    assertThat(hash3).isNotEqualTo(hash1);
  }

  @Test
  public void resolved_rpcHashingByChannelId() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdate(
        Collections.singletonList(
            Route.forAction(
                RouteMatch.withPathExactOnly(
                    "/" + TestMethodDescriptors.voidMethod().getFullMethodName()),
                RouteAction.forCluster(
                    cluster1,
                    Collections.singletonList(HashPolicy.forChannelId(false)),
                    null,
                    null,
                    false),
                ImmutableMap.of())));
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    InternalConfigSelector configSelector =
        resolutionResultCaptor.getValue().getAttributes().get(InternalConfigSelector.KEY);

    // First call, with header "custom-key": "value1".
    startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        ImmutableMap.of("custom-key", "value1"),
        CallOptions.DEFAULT);
    long hash1 = testCall.callOptions.getOption(XdsNameResolver.RPC_HASH_KEY);

    // Second call, with no custom header.
    startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        Collections.emptyMap(),
        CallOptions.DEFAULT);
    long hash2 = testCall.callOptions.getOption(XdsNameResolver.RPC_HASH_KEY);

    // A different resolver/Channel.
    resolver.shutdown();
    reset(mockListener);
    when(mockListener.onResult2(any())).thenReturn(Status.OK);
    when(mockRandom.nextLong()).thenReturn(123L);
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
        syncContext, scheduler,
        xdsClientPoolFactory, mockRandom, FilterRegistry.getDefaultRegistry(), rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdate(
        Collections.singletonList(
            Route.forAction(
                RouteMatch.withPathExactOnly(
                    "/" + TestMethodDescriptors.voidMethod().getFullMethodName()),
                RouteAction.forCluster(
                    cluster1,
                    Collections.singletonList(HashPolicy.forChannelId(false)),
                    null,
                    null,
                    false),
                ImmutableMap.of())));
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    configSelector = resolutionResultCaptor.getValue().getAttributes().get(
        InternalConfigSelector.KEY);

    // Third call, with no custom header.
    startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        Collections.emptyMap(),
        CallOptions.DEFAULT);
    long hash3 = testCall.callOptions.getOption(XdsNameResolver.RPC_HASH_KEY);

    assertThat(hash2).isEqualTo(hash1);
    assertThat(hash3).isNotEqualTo(hash1);
  }

  @Test
  public void resolved_routeActionHasAutoHostRewrite_emitsCallOptionForTheSame() {
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
        syncContext, scheduler, xdsClientPoolFactory, mockRandom,
        FilterRegistry.getDefaultRegistry(), rawBootstrap, metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdate(
        Collections.singletonList(
            Route.forAction(
                RouteMatch.withPathExactOnly(
                    "/" + TestMethodDescriptors.voidMethod().getFullMethodName()),
                RouteAction.forCluster(
                    cluster1,
                    Collections.singletonList(
                        HashPolicy.forHeader(false, "custom-key", null, null)),
                    null,
                    null,
                    true),
                ImmutableMap.of())));
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    InternalConfigSelector configSelector =
        resolutionResultCaptor.getValue().getAttributes().get(InternalConfigSelector.KEY);

    // First call, with header "custom-key": "custom-value".
    startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        ImmutableMap.of("custom-key", "custom-value"), CallOptions.DEFAULT);

    assertThat(testCall.callOptions.getOption(XdsNameResolver.AUTO_HOST_REWRITE_KEY)).isTrue();
  }

  @Test
  public void resolved_routeActionNoAutoHostRewrite_doesntEmitCallOptionForTheSame() {
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
        syncContext, scheduler, xdsClientPoolFactory, mockRandom,
        FilterRegistry.getDefaultRegistry(), rawBootstrap, metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdate(
        Collections.singletonList(
            Route.forAction(
                RouteMatch.withPathExactOnly(
                    "/" + TestMethodDescriptors.voidMethod().getFullMethodName()),
                RouteAction.forCluster(
                    cluster1,
                    Collections.singletonList(
                        HashPolicy.forHeader(false, "custom-key", null, null)),
                    null,
                    null,
                    false),
                ImmutableMap.of())));
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    InternalConfigSelector configSelector =
        resolutionResultCaptor.getValue().getAttributes().get(InternalConfigSelector.KEY);

    // First call, with header "custom-key": "custom-value".
    startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        ImmutableMap.of("custom-key", "custom-value"), CallOptions.DEFAULT);

    assertThat(testCall.callOptions.getOption(XdsNameResolver.AUTO_HOST_REWRITE_KEY)).isNull();
  }

  @SuppressWarnings("unchecked")
  @Test
  public void resolved_resourceUpdateAfterCallStarted() {
    InternalConfigSelector configSelector = resolveToClusters();
    assertCallSelectClusterResult(call1, configSelector, cluster1, 15.0);
    TestCall<?, ?> firstCall = testCall;

    reset(mockListener);
    when(mockListener.onResult2(any())).thenReturn(Status.OK);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdate(
        Arrays.asList(
            Route.forAction(
                RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
                RouteAction.forCluster(
                    "another-cluster", Collections.emptyList(),
                    TimeUnit.SECONDS.toNanos(20L), null, false),
                ImmutableMap.of()),
            Route.forAction(
                RouteMatch.withPathExactOnly(call2.getFullMethodNameForPath()),
                RouteAction.forCluster(
                    cluster2, Collections.emptyList(), TimeUnit.SECONDS.toNanos(15L),
                    null, false),
                ImmutableMap.of())));
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    // Updated service config still contains cluster1 while it is removed resource. New calls no
    // longer routed to cluster1.
    assertServiceConfigForLoadBalancingConfig(
        Arrays.asList(cluster1, cluster2, "another-cluster"),
        (Map<String, ?>) result.getServiceConfig().getConfig());
    assertThat(result.getAttributes().get(InternalConfigSelector.KEY))
        .isSameInstanceAs(configSelector);
    assertCallSelectClusterResult(call1, configSelector, "another-cluster", 20.0);

    firstCall.deliverErrorStatus();  // completes previous call
    // Two updates: one for XdsNameResolver releasing the cluster, and another for
    // XdsDependencyManager updating the XdsConfig
    verify(mockListener, times(3)).onResult2(resolutionResultCaptor.capture());
    result = resolutionResultCaptor.getValue();
    assertServiceConfigForLoadBalancingConfig(
        Arrays.asList(cluster2, "another-cluster"),
        (Map<String, ?>) result.getServiceConfig().getConfig());
    verifyNoMoreInteractions(mockListener);
  }

  @SuppressWarnings("unchecked")
  @Test
  public void resolved_resourceUpdatedBeforeCallStarted() {
    InternalConfigSelector configSelector = resolveToClusters();
    reset(mockListener);
    when(mockListener.onResult2(any())).thenReturn(Status.OK);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdate(
        Arrays.asList(
            Route.forAction(
                RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
                RouteAction.forCluster(
                    "another-cluster", Collections.emptyList(),
                    TimeUnit.SECONDS.toNanos(20L), null, false),
                ImmutableMap.of()),
            Route.forAction(
                RouteMatch.withPathExactOnly(call2.getFullMethodNameForPath()),
                RouteAction.forCluster(
                    cluster2, Collections.emptyList(), TimeUnit.SECONDS.toNanos(15L),
                    null, false),
                ImmutableMap.of())));
    // Two consecutive service config updates: one for removing clcuster1,
    // one for adding "another=cluster".
    verify(mockListener, times(3)).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    assertServiceConfigForLoadBalancingConfig(
        Arrays.asList(cluster2, "another-cluster"),
        (Map<String, ?>) result.getServiceConfig().getConfig());
    assertThat(result.getAttributes().get(InternalConfigSelector.KEY))
        .isSameInstanceAs(configSelector);
    assertCallSelectClusterResult(call1, configSelector, "another-cluster", 20.0);

    verifyNoMoreInteractions(mockListener);
  }

  @SuppressWarnings("unchecked")
  @Test
  public void resolved_raceBetweenCallAndRepeatedResourceUpdate() {
    InternalConfigSelector configSelector = resolveToClusters();
    assertCallSelectClusterResult(call1, configSelector, cluster1, 15.0);

    reset(mockListener);
    when(mockListener.onResult2(any())).thenReturn(Status.OK);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdate(
        Arrays.asList(
            Route.forAction(
                RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
                RouteAction.forCluster(
                    "another-cluster", Collections.emptyList(),
                    TimeUnit.SECONDS.toNanos(20L), null, false),
                ImmutableMap.of()),
            Route.forAction(
                RouteMatch.withPathExactOnly(call2.getFullMethodNameForPath()),
                RouteAction.forCluster(
                    cluster2, Collections.emptyList(),
                    TimeUnit.SECONDS.toNanos(15L), null, false),
                ImmutableMap.of())));

    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    assertServiceConfigForLoadBalancingConfig(
        Arrays.asList(cluster1, cluster2, "another-cluster"),
        (Map<String, ?>) result.getServiceConfig().getConfig());

    xdsClient.deliverLdsUpdate(
        Arrays.asList(
            Route.forAction(
                RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
                RouteAction.forCluster(
                    "another-cluster", Collections.emptyList(),
                    TimeUnit.SECONDS.toNanos(15L), null, false),
                ImmutableMap.of()),
            Route.forAction(
                RouteMatch.withPathExactOnly(call2.getFullMethodNameForPath()),
                RouteAction.forCluster(
                    cluster2, Collections.emptyList(),
                    TimeUnit.SECONDS.toNanos(15L), null, false),
                ImmutableMap.of())));
    verify(mockListener, times(2)).onResult2(resolutionResultCaptor.capture());
    assertCallSelectClusterResult(call1, configSelector, "another-cluster", 15.0);
  }

  @Test
  public void resolved_raceBetweenClusterReleasedAndResourceUpdateAddBackAgain() {
    InternalConfigSelector configSelector = resolveToClusters();
    assertCallSelectClusterResult(call1, configSelector, cluster1, 15.0);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdate(
        Collections.singletonList(
            Route.forAction(
                RouteMatch.withPathExactOnly(call2.getFullMethodNameForPath()),
                RouteAction.forCluster(
                    cluster2, Collections.emptyList(), TimeUnit.SECONDS.toNanos(15L),
                    null, false),
                ImmutableMap.of())));
    xdsClient.deliverLdsUpdate(
        Arrays.asList(
            Route.forAction(
                RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
                RouteAction.forCluster(
                    cluster1, Collections.emptyList(), TimeUnit.SECONDS.toNanos(15L),
                    null, false),
                ImmutableMap.of()),
            Route.forAction(
                RouteMatch.withPathExactOnly(call2.getFullMethodNameForPath()),
                RouteAction.forCluster(
                    cluster2, Collections.emptyList(), TimeUnit.SECONDS.toNanos(15L),
                    null, false),
                ImmutableMap.of())));
    testCall.deliverErrorStatus();
    verify(mockListener, times(3)).onResult2(resolutionResultCaptor.capture());
    assertServiceConfigForLoadBalancingConfig(
        Arrays.asList(cluster1, cluster2), resolutionResultCaptor.getAllValues().get(1));
    assertServiceConfigForLoadBalancingConfig(
        Arrays.asList(cluster1, cluster2), resolutionResultCaptor.getAllValues().get(2));
    assertServiceConfigForLoadBalancingConfig(
        Arrays.asList(cluster1, cluster2), resolutionResultCaptor.getAllValues().get(3));
  }

  @SuppressWarnings("unchecked")
  @Test
  public void resolved_simpleCallSucceeds_routeToWeightedCluster() {
    when(mockRandom.nextInt(anyInt())).thenReturn(90, 10);
    when(mockRandom.nextLong(anyLong())).thenReturn(90L, 10L);
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdate(
        Collections.singletonList(
            Route.forAction(
                RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
                RouteAction.forWeightedClusters(
                    Arrays.asList(
                        ClusterWeight.create(cluster1, 20, ImmutableMap.of()),
                        ClusterWeight.create(
                            cluster2, 80, ImmutableMap.of())),
                    Collections.emptyList(),
                    TimeUnit.SECONDS.toNanos(20L),
                    null, false),
                ImmutableMap.of())));
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    assertThat(result.getAddressesOrError().getValue()).isEmpty();
    assertServiceConfigForLoadBalancingConfig(
        Arrays.asList(cluster1, cluster2), (Map<String, ?>) result.getServiceConfig().getConfig());
    assertThat(result.getAttributes().get(XdsAttributes.XDS_CLIENT)).isNotNull();
    InternalConfigSelector configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    assertCallSelectClusterResult(call1, configSelector, cluster2, 20.0);
    assertCallSelectClusterResult(call1, configSelector, cluster1, 20.0);
  }

  /** Creates and delivers both CDS and EDS updates for the given clusters. */
  private static void createAndDeliverClusterUpdates(
      FakeXdsClient xdsClient, String... clusterNames) {
    for (String clusterName : clusterNames) {
      CdsUpdate.Builder forEds = CdsUpdate
          .forEds(clusterName, clusterName, null, null, null, null, false, null)
              .lbPolicyConfigJsonForTesting(ImmutableMap.of("round_robin", ImmutableMap.of()));
      xdsClient.deliverCdsUpdate(clusterName, forEds.build());
      EdsUpdate edsUpdate = new EdsUpdate(clusterName,
          XdsTestUtils.createMinimalLbEndpointsMap("127.0.0.3"), Collections.emptyList());
      xdsClient.deliverEdsUpdate(clusterName, edsUpdate);
    }
  }

  @Test
  public void resolved_simpleCallSucceeds_routeToRls() {
    when(mockRandom.nextInt(anyInt())).thenReturn(90, 10);
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdate(
        Collections.singletonList(
            Route.forAction(
                RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
                RouteAction.forClusterSpecifierPlugin(
                    NamedPluginConfig.create(
                        "rls-plugin-foo",
                        RlsPluginConfig.create(
                            ImmutableMap.of("lookupService", "rls-cbt.googleapis.com"))),
                    Collections.emptyList(),
                    TimeUnit.SECONDS.toNanos(20L),
                    null, false),
                ImmutableMap.of())));
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    assertThat(result.getAddressesOrError().getValue()).isEmpty();
    @SuppressWarnings("unchecked")
    Map<String, ?> resultServiceConfig = (Map<String, ?>) result.getServiceConfig().getConfig();
    List<Map<String, ?>> rawLbConfigs =
        JsonUtil.getListOfObjects(resultServiceConfig, "loadBalancingConfig");
    Map<String, ?> lbConfig = Iterables.getOnlyElement(rawLbConfigs);
    assertThat(lbConfig.keySet()).containsExactly("cluster_manager_experimental");
    Map<String, ?> clusterManagerLbConfig =
        JsonUtil.getObject(lbConfig, "cluster_manager_experimental");
    Map<String, ?> expectedRlsLbConfig = ImmutableMap.of(
        "routeLookupConfig",
        ImmutableMap.of("lookupService", "rls-cbt.googleapis.com"),
        "childPolicy",
        ImmutableList.of(ImmutableMap.of("cds_experimental", ImmutableMap.of("is_dynamic", true))),
        "childPolicyConfigTargetFieldName",
        "cluster");
    Map<String, ?> expectedClusterManagerLbConfig = ImmutableMap.of(
        "childPolicy",
        ImmutableMap.of(
            "cluster_specifier_plugin:rls-plugin-foo",
            ImmutableMap.of(
                "lbPolicy",
                ImmutableList.of(ImmutableMap.of("rls_experimental", expectedRlsLbConfig)))));
    assertThat(clusterManagerLbConfig).isEqualTo(expectedClusterManagerLbConfig);

    assertThat(result.getAttributes().get(XdsAttributes.XDS_CLIENT)).isNotNull();
    InternalConfigSelector configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    assertCallSelectRlsPluginResult(
        call1, configSelector, "rls-plugin-foo", 20.0);

    // config changed
    xdsClient.deliverLdsUpdate(
        Collections.singletonList(
            Route.forAction(
                RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
                RouteAction.forClusterSpecifierPlugin(
                    NamedPluginConfig.create(
                        "rls-plugin-foo",
                        RlsPluginConfig.create(
                            // changed
                            ImmutableMap.of("lookupService", "rls-cbt-2.googleapis.com"))),
                    Collections.emptyList(),
                    // changed
                    TimeUnit.SECONDS.toNanos(30L),
                    null, false),
                ImmutableMap.of())));
    verify(mockListener, times(2)).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result2 = resolutionResultCaptor.getValue();
    @SuppressWarnings("unchecked")
    Map<String, ?> resultServiceConfig2 = (Map<String, ?>) result2.getServiceConfig().getConfig();
    List<Map<String, ?>> rawLbConfigs2 =
        JsonUtil.getListOfObjects(resultServiceConfig2, "loadBalancingConfig");
    Map<String, ?> lbConfig2 = Iterables.getOnlyElement(rawLbConfigs2);
    assertThat(lbConfig2.keySet()).containsExactly("cluster_manager_experimental");
    Map<String, ?> clusterManagerLbConfig2 =
        JsonUtil.getObject(lbConfig2, "cluster_manager_experimental");
    Map<String, ?> expectedRlsLbConfig2 = ImmutableMap.of(
        "routeLookupConfig",
        ImmutableMap.of("lookupService", "rls-cbt-2.googleapis.com"),
        "childPolicy",
        ImmutableList.of(ImmutableMap.of("cds_experimental", ImmutableMap.of("is_dynamic", true))),
        "childPolicyConfigTargetFieldName",
        "cluster");
    Map<String, ?> expectedClusterManagerLbConfig2 = ImmutableMap.of(
        "childPolicy",
        ImmutableMap.of(
            "cluster_specifier_plugin:rls-plugin-foo",
            ImmutableMap.of(
                "lbPolicy",
                ImmutableList.of(ImmutableMap.of("rls_experimental", expectedRlsLbConfig2)))));
    assertThat(clusterManagerLbConfig2).isEqualTo(expectedClusterManagerLbConfig2);

    InternalConfigSelector configSelector2 = result.getAttributes().get(InternalConfigSelector.KEY);
    assertCallSelectRlsPluginResult(
        call1, configSelector2, "rls-plugin-foo", 30.0);
  }

  // Begin filter state tests.

  /**
   * Verifies the lifecycle of HCM filter instances across LDS updates.
   *
   * <p>Filter instances:
   *   1. Must have one unique instance per HCM filter name.
   *   2. Must be reused when an LDS update with HCM contains a filter with the same name.
   *   3. Must be shutdown (closed) when an HCM in a LDS update doesn't a filter with the same name.
   */
  @Test
  public void filterState_survivesLds() {
    StatefulFilter.Provider statefulFilterProvider = filterStateTestSetupResolver();
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    VirtualHost vhost = filterStateTestVhost();

    // LDS 1.
    xdsClient.deliverLdsUpdateWithFilters(vhost, filterStateTestConfigs(STATEFUL_1, STATEFUL_2));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    assertClusterResolutionResult(call1, cluster1);
    ImmutableList<StatefulFilter> lds1Snapshot = statefulFilterProvider.getAllInstances();
    // Verify that StatefulFilter with different filter names result in different Filter instances.
    assertWithMessage("LDS 1: expected to create filter instances").that(lds1Snapshot).hasSize(2);
    // Naming: lds<LDS#>Filter<name#>
    StatefulFilter lds1Filter1 = lds1Snapshot.get(0);
    StatefulFilter lds1Filter2 = lds1Snapshot.get(1);
    assertThat(lds1Filter1).isNotSameInstanceAs(lds1Filter2);
    // Redundant check just in case StatefulFilter synchronization is broken.
    assertThat(lds1Filter1.idx).isEqualTo(0);
    assertThat(lds1Filter2.idx).isEqualTo(1);

    // LDS 2: filter configs with the same names.
    xdsClient.deliverLdsUpdateWithFilters(vhost, filterStateTestConfigs(STATEFUL_1, STATEFUL_2));
    assertClusterResolutionResult(call1, cluster1);
    ImmutableList<StatefulFilter> lds2Snapshot = statefulFilterProvider.getAllInstances();
    // Filter names hasn't changed, so expecting no new StatefulFilter instances.
    assertWithMessage("LDS 2: Expected Filter instances to be reused across LDS updates")
        .that(lds2Snapshot).isEqualTo(lds1Snapshot);

    // LDS 3: Filter "STATEFUL_2" removed.
    xdsClient.deliverLdsUpdateWithFilters(vhost, filterStateTestConfigs(STATEFUL_1));
    assertClusterResolutionResult(call1, cluster1);
    ImmutableList<StatefulFilter> lds3Snapshot = statefulFilterProvider.getAllInstances();
    // Again, no new StatefulFilter instances should be created.
    assertWithMessage("LDS 3: Expected Filter instances to be reused across LDS updates")
        .that(lds3Snapshot).isEqualTo(lds1Snapshot);
    // Verify the shutdown state.
    assertThat(lds1Filter1.isShutdown()).isFalse();
    assertWithMessage("LDS 3: Expected %s to be shut down", lds1Filter2)
        .that(lds1Filter2.isShutdown()).isTrue();

    // LDS 4: Filter "STATEFUL_2" added back.
    xdsClient.deliverLdsUpdateWithFilters(vhost, filterStateTestConfigs(STATEFUL_1, STATEFUL_2));
    assertClusterResolutionResult(call1, cluster1);
    ImmutableList<StatefulFilter> lds4Snapshot = statefulFilterProvider.getAllInstances();
    // Filter "STATEFUL_2" should be treated as any other new filter name in an LDS update:
    // a new instance should be created.
    assertWithMessage("LDS 4: Expected a new filter instance for %s", STATEFUL_2)
        .that(lds4Snapshot).hasSize(3);
    StatefulFilter lds4Filter2 = lds4Snapshot.get(2);
    assertThat(lds4Filter2.idx).isEqualTo(2);
    assertThat(lds4Filter2).isNotSameInstanceAs(lds1Filter2);
    assertThat(lds4Snapshot).containsAtLeastElementsIn(lds1Snapshot);
    // Verify the shutdown state.
    assertThat(lds1Filter1.isShutdown()).isFalse();
    assertThat(lds1Filter2.isShutdown()).isTrue();
    assertThat(lds4Filter2.isShutdown()).isFalse();
  }

  /**
   * Verifies the lifecycle of HCM filter instances across RDS updates.
   *
   * <p>Filter instances:
   *   1. Must have instantiated by the initial LDS/RDS.
   *   2. Must be reused by all subsequent RDS updates.
   *   3. Must be not shutdown (closed) by valid RDS updates.
   */
  @Test
  public void filterState_survivesRds() {
    StatefulFilter.Provider statefulFilterProvider = filterStateTestSetupResolver();
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();

    // LDS 1.
    xdsClient.deliverLdsUpdateForRdsNameWithFilters(RDS_RESOURCE_NAME,
        filterStateTestConfigs(STATEFUL_1, STATEFUL_2));
    // RDS 1.
    VirtualHost vhost1 = filterStateTestVhost();
    xdsClient.deliverRdsUpdate(RDS_RESOURCE_NAME, vhost1);
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    assertClusterResolutionResult(call1, cluster1);
    // Initial RDS update should not generate Filter instances.
    ImmutableList<StatefulFilter> rds1Snapshot = statefulFilterProvider.getAllInstances();
    // Verify that StatefulFilter with different filter names result in different Filter instances.
    assertWithMessage("RDS 1: expected to create filter instances").that(rds1Snapshot).hasSize(2);
    // Naming: lds<LDS#>Filter<name#>
    StatefulFilter lds1Filter1 = rds1Snapshot.get(0);
    StatefulFilter lds1Filter2 = rds1Snapshot.get(1);
    assertThat(lds1Filter1).isNotSameInstanceAs(lds1Filter2);

    // RDS 2: exactly the same as RDS 1.
    xdsClient.deliverRdsUpdate(RDS_RESOURCE_NAME, vhost1);
    assertClusterResolutionResult(call1, cluster1);
    ImmutableList<StatefulFilter> rds2Snapshot = statefulFilterProvider.getAllInstances();
    // Neither should any subsequent RDS updates.
    assertWithMessage("RDS 2: Expected Filter instances to be reused across RDS route updates")
        .that(rds2Snapshot).isEqualTo(rds1Snapshot);

    // RDS 3: Contains a per-route override for STATEFUL_1.
    VirtualHost vhost3 = filterStateTestVhost(ImmutableMap.of(
        STATEFUL_1, new StatefulFilter.Config("RDS3")
    ));
    xdsClient.deliverRdsUpdate(RDS_RESOURCE_NAME, vhost3);
    assertClusterResolutionResult(call1, cluster1);
    ImmutableList<StatefulFilter> rds3Snapshot = statefulFilterProvider.getAllInstances();
    // As with any other Route update, typed_per_filter_config overrides should not result in
    // creating new filter instances.
    assertWithMessage("RDS 3: Expected Filter instances to be reused on per-route filter overrides")
        .that(rds3Snapshot).isEqualTo(rds1Snapshot);
  }

  /**
   * Verifies a special case where an existing filter is has a different typeUrl in a subsequent
   * LDS update.
   *
   * <p>Expectations:
   *   1. The old filter instance must be shutdown.
   *   2. A new filter instance must be created for the new filter with different typeUrl.
   */
  @Test
  public void filterState_specialCase_sameNameDifferentTypeUrl() {
    // Prepare filter registry with StatefulFilter of different typeUrl.
    StatefulFilter.Provider statefulFilterProvider = new StatefulFilter.Provider();
    String altTypeUrl = "type.googleapis.com/grpc.test.AltStatefulFilter";
    StatefulFilter.Provider altStatefulFilterProvider = new StatefulFilter.Provider(altTypeUrl);
    FilterRegistry filterRegistry = FilterRegistry.newRegistry()
        .register(statefulFilterProvider, altStatefulFilterProvider, ROUTER_FILTER_PROVIDER);
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
        syncContext, scheduler, xdsClientPoolFactory, mockRandom, filterRegistry, rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(mockListener);

    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    VirtualHost vhost = filterStateTestVhost();

    // LDS 1.
    xdsClient.deliverLdsUpdateWithFilters(vhost, filterStateTestConfigs(STATEFUL_1, STATEFUL_2));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    assertClusterResolutionResult(call1, cluster1);
    ImmutableList<StatefulFilter> lds1Snapshot = statefulFilterProvider.getAllInstances();
    ImmutableList<StatefulFilter> lds1SnapshotAlt = altStatefulFilterProvider.getAllInstances();
    // Verify that StatefulFilter with different filter names result in different Filter instances.
    assertWithMessage("LDS 1: expected to create filter instances").that(lds1Snapshot).hasSize(2);
    // Naming: lds<LDS#>Filter<name#>
    StatefulFilter lds1Filter1 = lds1Snapshot.get(0);
    StatefulFilter lds1Filter2 = lds1Snapshot.get(1);
    assertThat(lds1Filter1).isNotSameInstanceAs(lds1Filter2);
    // Nothing in the alternative provider.
    assertThat(lds1SnapshotAlt).isEmpty();

    // LDS 2: Filter STATEFUL_2 present, but with a different typeUrl: altTypeUrl.
    ImmutableList<NamedFilterConfig> filterConfigs = ImmutableList.of(
        new NamedFilterConfig(STATEFUL_1, new StatefulFilter.Config(STATEFUL_1)),
        new NamedFilterConfig(STATEFUL_2, new StatefulFilter.Config(STATEFUL_2, altTypeUrl)),
        new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG)
    );
    xdsClient.deliverLdsUpdateWithFilters(vhost, filterConfigs);
    assertClusterResolutionResult(call1, cluster1);
    ImmutableList<StatefulFilter> lds2Snapshot = statefulFilterProvider.getAllInstances();
    ImmutableList<StatefulFilter> lds2SnapshotAlt = altStatefulFilterProvider.getAllInstances();
    // Filter "STATEFUL_2" has different typeUrl, and should be treated as a new filter.
    // No changes in the snapshot of normal stateful filters.
    assertWithMessage("LDS 2: expected a new filter instance of different type")
        .that(lds2Snapshot).isEqualTo(lds1Snapshot);
    // A new filter instance is created by altStatefulFilterProvider.
    assertWithMessage("LDS 2: expected a new filter instance for type %s", altTypeUrl)
        .that(lds2SnapshotAlt).hasSize(1);
    StatefulFilter lds2Filter2Alt = lds2SnapshotAlt.get(0);
    assertThat(lds2Filter2Alt).isNotSameInstanceAs(lds1Filter2);
    // Verify the shutdown state.
    assertThat(lds1Filter1.isShutdown()).isFalse();
    assertThat(lds1Filter2.isShutdown()).isTrue();
    assertThat(lds2Filter2Alt.isShutdown()).isFalse();
  }

  /**
   * Verifies that all filter instances are shutdown (closed) on LDS resource not found.
   */
  @Test
  public void filterState_shutdown_onLdsNotFound() {
    StatefulFilter.Provider statefulFilterProvider = filterStateTestSetupResolver();
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    VirtualHost vhost = filterStateTestVhost();

    // LDS 1.
    xdsClient.deliverLdsUpdateWithFilters(vhost, filterStateTestConfigs(STATEFUL_1, STATEFUL_2));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    assertClusterResolutionResult(call1, cluster1);
    ImmutableList<StatefulFilter> lds1Snapshot = statefulFilterProvider.getAllInstances();
    assertWithMessage("LDS 1: expected to create filter instances").that(lds1Snapshot).hasSize(2);
    // Naming: lds<LDS#>Filter<name#>
    StatefulFilter lds1Filter1 = lds1Snapshot.get(0);
    StatefulFilter lds1Filter2 = lds1Snapshot.get(1);

    // LDS 2: resource not found.
    reset(mockListener);
    when(mockListener.onResult2(any())).thenReturn(Status.OK);
    xdsClient.deliverLdsResourceNotFound();
    assertEmptyResolutionResult(expectedLdsResourceName);
    // Verify shutdown.
    assertThat(lds1Filter1.isShutdown()).isTrue();
    assertThat(lds1Filter2.isShutdown()).isTrue();
  }

  @Test
  public void filterState_noShutdown_onLdsDeletion() {
    StatefulFilter.Provider statefulFilterProvider = filterStateTestSetupResolver();
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    VirtualHost vhost = filterStateTestVhost();

    xdsClient.deliverLdsUpdateWithFilters(vhost, filterStateTestConfigs(STATEFUL_1, STATEFUL_2));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    assertClusterResolutionResult(call1, cluster1);
    ImmutableList<StatefulFilter> lds1Snapshot = statefulFilterProvider.getAllInstances();
    assertWithMessage("LDS 1: expected to create filter instances").that(lds1Snapshot).hasSize(2);
    StatefulFilter lds1Filter1 = lds1Snapshot.get(0);
    StatefulFilter lds1Filter2 = lds1Snapshot.get(1);

    // LDS 2: Deliver a resource deletion, which is now an ambient error.
    reset(mockListener);
    when(mockListener.onResult2(any())).thenReturn(Status.OK);
    xdsClient.deliverLdsResourceDeletion();

    // With an ambient error, no new resolution should happen.
    verify(mockListener, never()).onResult2(any());

    // Verify that the filters are NOT shut down.
    assertThat(lds1Filter1.isShutdown()).isFalse();
    assertThat(lds1Filter2.isShutdown()).isFalse();
  }

  /**
   * Verifies that all filter instances are shutdown (closed) on LDS ResourceWatcher shutdown.
   */
  @Test
  public void filterState_shutdown_onResolverShutdown() {
    StatefulFilter.Provider statefulFilterProvider = filterStateTestSetupResolver();
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    VirtualHost vhost = filterStateTestVhost();

    // LDS 1.
    xdsClient.deliverLdsUpdateWithFilters(vhost, filterStateTestConfigs(STATEFUL_1, STATEFUL_2));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    assertClusterResolutionResult(call1, cluster1);
    ImmutableList<StatefulFilter> lds1Snapshot = statefulFilterProvider.getAllInstances();
    assertWithMessage("LDS 1: expected to create filter instances").that(lds1Snapshot).hasSize(2);
    // Naming: lds<LDS#>Filter<name#>
    StatefulFilter lds1Filter1 = lds1Snapshot.get(0);
    StatefulFilter lds1Filter2 = lds1Snapshot.get(1);

    // Shutdown.
    resolver.shutdown();
    resolver = null;  // no need to shutdown again in the teardown.
    // Verify shutdown.
    assertThat(lds1Filter1.isShutdown()).isTrue();
    assertThat(lds1Filter2.isShutdown()).isTrue();
  }

  /**
   * Verifies that all filter instances are shutdown (closed) on RDS resource not found.
   */
  @Test
  public void filterState_shutdown_onRdsNotFound() {
    StatefulFilter.Provider statefulFilterProvider = filterStateTestSetupResolver();
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdateForRdsNameWithFilters(
        RDS_RESOURCE_NAME,
        filterStateTestConfigs(STATEFUL_1, STATEFUL_2));
    xdsClient.deliverRdsUpdate(
        RDS_RESOURCE_NAME,
        Collections.singletonList(filterStateTestVhost()));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    assertClusterResolutionResult(call1, cluster1);

    ImmutableList<StatefulFilter> rds1Snapshot = statefulFilterProvider.getAllInstances();
    assertWithMessage("RDS 1: Expected to create filter instances").that(rds1Snapshot).hasSize(2);
    StatefulFilter rds1Filter1 = rds1Snapshot.get(0);
    StatefulFilter rds1Filter2 = rds1Snapshot.get(1);
    assertThat(rds1Filter1.isShutdown()).isFalse();
    assertThat(rds1Filter2.isShutdown()).isFalse();

    reset(mockListener);
    when(mockListener.onResult2(any())).thenReturn(Status.OK);
    xdsClient.deliverRdsResourceNotFound(RDS_RESOURCE_NAME);

    assertEmptyResolutionResult(RDS_RESOURCE_NAME);
    assertThat(rds1Filter1.isShutdown()).isTrue();
    assertThat(rds1Filter2.isShutdown()).isTrue();
  }

  @Test
  public void filterState_noShutdown_onRdsAmbientError() {
    StatefulFilter.Provider statefulFilterProvider = filterStateTestSetupResolver();
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();

    // LDS 1.
    xdsClient.deliverLdsUpdateForRdsNameWithFilters(RDS_RESOURCE_NAME,
        filterStateTestConfigs(STATEFUL_1, STATEFUL_2));
    // RDS 1: Standard vhost with a route.
    xdsClient.deliverRdsUpdate(RDS_RESOURCE_NAME, filterStateTestVhost());
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    assertClusterResolutionResult(call1, cluster1);
    ImmutableList<StatefulFilter> rds1Snapshot = statefulFilterProvider.getAllInstances();
    assertWithMessage("RDS 1: expected to create filter instances").that(rds1Snapshot).hasSize(2);
    // Naming: lds<LDS#>Filter<name#>
    StatefulFilter lds1Filter1 = rds1Snapshot.get(0);
    StatefulFilter lds1Filter2 = rds1Snapshot.get(1);

    // RDS 2: RDS_RESOURCE_NAME not found.
    reset(mockListener);
    when(mockListener.onResult2(any())).thenReturn(Status.OK);
    xdsClient.deliverRdsAmbientError(RDS_RESOURCE_NAME, Status.NOT_FOUND);
    verify(mockListener, never()).onResult2(any());
    assertThat(lds1Filter1.isShutdown()).isFalse();
    assertThat(lds1Filter2.isShutdown()).isFalse();
  }

  @Test
  public void filterState_postSwapClose_onValidUpdateAndError() {
    StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();
    FilterRegistry registry = FilterRegistry.newRegistry()
        .register(statefulProvider, ROUTER_FILTER_PROVIDER);
    AtomicReference<Consumer<ResolutionResult>> onResult2Callback = new AtomicReference<>();
    NameResolver.Listener2 realListener = new NameResolver.Listener2() {
      @Override
      public Status onResult2(ResolutionResult resolutionResult) {
        Consumer<ResolutionResult> callback = onResult2Callback.get();
        if (callback != null) {
          callback.accept(resolutionResult);
        }
        return Status.OK;
      }

      @Override
      public void onResult(ResolutionResult resolutionResult) {
        onResult2(resolutionResult);
      }

      @Override
      public void onError(Status error) {
        throw new AssertionError("Unexpected onError: " + error);
      }
    };
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
        syncContext, scheduler, xdsClientPoolFactory, mockRandom, registry, rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(realListener);

    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    VirtualHost vhost = filterStateTestVhost();

    // LDS 1: create STATEFUL_1 and STATEFUL_2.
    xdsClient.deliverLdsUpdateWithFilters(vhost, filterStateTestConfigs(STATEFUL_1, STATEFUL_2));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    assertThat(statefulProvider.getAllInstances()).hasSize(2);
    StatefulFilter filter1 = statefulProvider.getInstance(0);
    StatefulFilter filter2 = statefulProvider.getInstance(1);
    assertThat(filter1.isShutdown()).isFalse();
    assertThat(filter2.isShutdown()).isFalse();

    // LDS 2: remove STATEFUL_2; filter2 must still be open during onResult2 and closed post-swap.
    AtomicBoolean onResult2Invoked = new AtomicBoolean();
    AtomicBoolean filter2ClosedDuringOnResult2 = new AtomicBoolean(true);
    onResult2Callback.set(result -> {
      onResult2Invoked.set(true);
      filter2ClosedDuringOnResult2.set(filter2.isShutdown());
      InternalConfigSelector selector = result.getAttributes().get(InternalConfigSelector.KEY);
      Result selected = selector.selectConfig(
          newPickSubchannelArgs(call1.methodDescriptor, new Metadata(), CallOptions.DEFAULT));
      assertThat(selected.getStatus().isOk()).isTrue();
    });
    xdsClient.deliverLdsUpdateWithFilters(vhost, filterStateTestConfigs(STATEFUL_1));
    assertThat(onResult2Invoked.get()).isTrue();
    assertThat(filter2ClosedDuringOnResult2.get()).isFalse();
    assertThat(filter2.isShutdown()).isTrue();
    assertThat(filter1.isShutdown()).isFalse();

    // LDS NOT_FOUND: cleanUpRoutes swaps routingConfig & notifies onResult2 BEFORE closing filter1.
    AtomicBoolean errorOnResult2Invoked = new AtomicBoolean();
    AtomicBoolean filter1ClosedDuringErrorOnResult2 = new AtomicBoolean(true);
    onResult2Callback.set(result -> {
      errorOnResult2Invoked.set(true);
      filter1ClosedDuringErrorOnResult2.set(filter1.isShutdown());
      InternalConfigSelector selector = result.getAttributes().get(InternalConfigSelector.KEY);
      Result selected = selector.selectConfig(
          newPickSubchannelArgs(call1.methodDescriptor, new Metadata(), CallOptions.DEFAULT));
      assertThat(selected.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
    });
    xdsClient.deliverLdsResourceNotFound();
    assertThat(errorOnResult2Invoked.get()).isTrue();
    assertThat(filter1ClosedDuringErrorOnResult2.get()).isFalse();
    assertThat(filter1.isShutdown()).isTrue();
  }

  @Test
  public void filterState_rollbackOnNewInstanceAndBuildClientInterceptorThrow() {
    StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();
    String failNewType = "type.googleapis.com/grpc.test.ClientFailNew";
    ClientLifecycleFilterProvider failNewProvider = new ClientLifecycleFilterProvider(failNewType);
    failNewProvider.throwOnNewInstance = new RuntimeException("newInstance boom");

    String failBuildType = "type.googleapis.com/grpc.test.ClientFailBuild";
    ClientLifecycleFilterProvider failBuildProvider =
        new ClientLifecycleFilterProvider(failBuildType);
    failBuildProvider.throwOnOverrideLabel = "bad";
    failBuildProvider.buildException = new RuntimeException("build boom");

    String rollbackThrowCloseType = "type.googleapis.com/grpc.test.RollbackThrowClose";
    RuntimeException rollbackCloseErr = new RuntimeException("rollback close boom");
    ClientLifecycleFilterProvider rollbackThrowCloseProvider =
        new ClientLifecycleFilterProvider(rollbackThrowCloseType);
    rollbackThrowCloseProvider.onClose = filter -> {
      throw rollbackCloseErr;
    };

    FilterRegistry registry = FilterRegistry.newRegistry().register(
        statefulProvider,
        failNewProvider,
        failBuildProvider,
        rollbackThrowCloseProvider,
        ROUTER_FILTER_PROVIDER);
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
        syncContext, scheduler, xdsClientPoolFactory, mockRandom, registry, rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(mockListener);

    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    NamedFilterConfig routerCfg =
        new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG);

    // LDS 1: establish live routing config on cluster1 with STATEFUL_1.
    xdsClient.deliverLdsUpdateWithFilters(
        filterStateTestVhost(), filterStateTestConfigs(STATEFUL_1));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    InternalConfigSelector configSelector =
        resolutionResultCaptor.getValue().getAttributes().get(InternalConfigSelector.KEY);
    assertCallSelectClusterResult(call1, configSelector, cluster1, null);
    StatefulFilter liveFilter1 = statefulProvider.getInstance(0);
    assertThat(liveFilter1.isShutdown()).isFalse();
    reset(mockListener);
    when(mockListener.onResult2(any())).thenReturn(Status.OK);

    // Case A: newInstance throws mid-staging; previously created filters are rolled back with
    // close errors attached as suppressed, while liveFilter1 and cluster1 remain untouched.
    Route routeToCluster2 = Route.forAction(
        RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
        RouteAction.forCluster(cluster2, NO_HASH_POLICIES, null, null, true),
        NO_FILTER_OVERRIDES);
    VirtualHost vhostCluster2 = VirtualHost.create(
        "vhost-c2",
        ImmutableList.of(expectedLdsResourceName),
        ImmutableList.of(routeToCluster2),
        NO_FILTER_OVERRIDES);
    xdsClient.deliverLdsUpdateWithFilters(vhostCluster2, ImmutableList.of(
        new NamedFilterConfig(STATEFUL_1, new StatefulFilter.Config(STATEFUL_1)),
        new NamedFilterConfig(STATEFUL_2, new StatefulFilter.Config(STATEFUL_2)),
        new NamedFilterConfig(
            "rollback_throw", new ClientLifecycleFilterConfig(rollbackThrowCloseType, "rb")),
        new NamedFilterConfig(
            "fail_new", new ClientLifecycleFilterConfig(failNewType, "fn")),
        routerCfg));
    AssertionError errA = assertThrows(
        AssertionError.class, () -> createAndDeliverClusterUpdates(xdsClient, cluster2));
    assertThat(errA.getCause()).isSameInstanceAs(failNewProvider.throwOnNewInstance);
    assertThat(errA.getCause().getSuppressed()).asList().containsExactly(rollbackCloseErr);
    assertThat(statefulProvider.getAllInstances()).hasSize(2);
    assertThat(statefulProvider.getInstance(1).isShutdown()).isTrue();
    assertThat(rollbackThrowCloseProvider.instances).hasSize(1);
    assertThat(rollbackThrowCloseProvider.instances.get(0).closedCount.get()).isEqualTo(1);
    assertThat(liveFilter1.isShutdown()).isFalse();
    verify(mockListener, never()).onResult2(any());
    assertCallSelectClusterResult(call1, configSelector, cluster1, null);

    // Case B: buildClientInterceptor throws during route building; all newly created filters are
    // rolled back with close errors suppressed, and clusterRefs/routingConfig/activeFilters remain
    // untouched.
    Route badRouteToCluster2 = Route.forAction(
        RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
        RouteAction.forCluster(cluster2, NO_HASH_POLICIES, null, null, true),
        ImmutableMap.of("fail_build", new ClientLifecycleFilterConfig(failBuildType, "bad")));
    VirtualHost vhostBadCluster2 = VirtualHost.create(
        "vhost-c2-bad",
        ImmutableList.of(expectedLdsResourceName),
        ImmutableList.of(badRouteToCluster2),
        NO_FILTER_OVERRIDES);
    AssertionError errB = assertThrows(AssertionError.class, () ->
        xdsClient.deliverLdsUpdateWithFilters(vhostBadCluster2, ImmutableList.of(
            new NamedFilterConfig(STATEFUL_1, new StatefulFilter.Config(STATEFUL_1)),
            new NamedFilterConfig(STATEFUL_2, new StatefulFilter.Config(STATEFUL_2)),
            new NamedFilterConfig(
                "rollback_throw", new ClientLifecycleFilterConfig(rollbackThrowCloseType, "rb")),
            new NamedFilterConfig(
                "fail_build", new ClientLifecycleFilterConfig(failBuildType, "ok")),
            routerCfg)));
    assertThat(errB.getCause()).isSameInstanceAs(failBuildProvider.buildException);
    assertThat(errB.getCause().getSuppressed()).asList().containsExactly(rollbackCloseErr);
    assertThat(statefulProvider.getAllInstances()).hasSize(3);
    assertThat(statefulProvider.getInstance(2).isShutdown()).isTrue();
    assertThat(rollbackThrowCloseProvider.instances).hasSize(2);
    assertThat(rollbackThrowCloseProvider.instances.get(1).closedCount.get()).isEqualTo(1);
    assertThat(failBuildProvider.instances).hasSize(1);
    assertThat(failBuildProvider.instances.get(0).closedCount.get()).isEqualTo(1);
    assertThat(liveFilter1.isShutdown()).isFalse();
    verify(mockListener, never()).onResult2(any());
    assertCallSelectClusterResult(call1, configSelector, cluster1, null);

    // Subsequent valid LDS back to cluster1 cancels cluster2's CDS watch, confirming no cluster2
    // subscription was leaked into clusterRefs during either failed update.
    xdsClient.deliverLdsUpdateWithFilters(
        filterStateTestVhost(), filterStateTestConfigs(STATEFUL_1));
    assertThat(xdsClient.cdsWatchers.get(cluster2)).isEmpty();
    assertThat(liveFilter1.isShutdown()).isFalse();
    assertClusterResolutionResult(call1, cluster1);
  }

  @Test
  public void filterState_closeResilience_allFiltersClosedWithSuppressedAndShutdownReturnsClient() {
    String throwCloseType1 = "type.googleapis.com/grpc.test.ThrowClose1";
    String throwCloseType2 = "type.googleapis.com/grpc.test.ThrowClose2";
    RuntimeException err1 = new RuntimeException("close boom 1");
    RuntimeException err2 = new RuntimeException("close boom 2");

    ClientLifecycleFilterProvider throwProvider1 =
        new ClientLifecycleFilterProvider(throwCloseType1);
    throwProvider1.onClose = filter -> {
      throw err1;
    };
    ClientLifecycleFilterProvider throwProvider2 =
        new ClientLifecycleFilterProvider(throwCloseType2);
    throwProvider2.onClose = filter -> {
      throw err2;
    };
    StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();

    FilterRegistry registry = FilterRegistry.newRegistry().register(
        throwProvider1, throwProvider2, statefulProvider, ROUTER_FILTER_PROVIDER);
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
        syncContext, scheduler, xdsClientPoolFactory, mockRandom, registry, rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(mockListener);

    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    VirtualHost vhost = filterStateTestVhost();
    NamedFilterConfig throwCfg1 =
        new NamedFilterConfig("t1", new ClientLifecycleFilterConfig(throwCloseType1, "1"));
    NamedFilterConfig throwCfg2 =
        new NamedFilterConfig("t2", new ClientLifecycleFilterConfig(throwCloseType2, "2"));
    NamedFilterConfig routerCfg =
        new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG);

    // LDS 1: install two throwing-close filters and one normal StatefulFilter.
    xdsClient.deliverLdsUpdateWithFilters(vhost, ImmutableList.of(
        throwCfg1,
        new NamedFilterConfig(STATEFUL_1, new StatefulFilter.Config(STATEFUL_1)),
        throwCfg2,
        routerCfg));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    assertClusterResolutionResult(call1, cluster1);
    ClientLifecycleFilter tFilter1 = throwProvider1.instances.get(0);
    ClientLifecycleFilter tFilter2 = throwProvider2.instances.get(0);
    StatefulFilter sFilter1 = statefulProvider.getInstance(0);

    // LDS 2: remove all three; every filter is closed and the second exception is suppressed.
    AssertionError thrown = assertThrows(AssertionError.class, () ->
        xdsClient.deliverLdsUpdateWithFilters(vhost, ImmutableList.of(routerCfg)));
    Throwable primary = thrown.getCause();
    assertThat(primary.getSuppressed()).hasLength(1);
    assertThat(ImmutableList.of(primary, primary.getSuppressed()[0]))
        .containsExactly(err1, err2);
    assertThat(tFilter1.closedCount.get()).isEqualTo(1);
    assertThat(tFilter2.closedCount.get()).isEqualTo(1);
    assertThat(sFilter1.isShutdown()).isTrue();
    assertClusterResolutionResult(call1, cluster1);

    // LDS 3 + resolver.shutdown(): all filters close and xdsClient is still returned to the pool.
    xdsClient.deliverLdsUpdateWithFilters(vhost, ImmutableList.of(
        throwCfg1,
        new NamedFilterConfig(STATEFUL_1, new StatefulFilter.Config(STATEFUL_1)),
        routerCfg));
    ClientLifecycleFilter tFilter3 = throwProvider1.instances.get(1);
    StatefulFilter sFilter2 = statefulProvider.getInstance(1);

    RuntimeException shutdownErr = assertThrows(RuntimeException.class, () -> resolver.shutdown());
    resolver = null;
    assertThat(shutdownErr).isSameInstanceAs(err1);
    assertThat(tFilter3.closedCount.get()).isEqualTo(1);
    assertThat(sFilter2.isShutdown()).isTrue();
    assertThat(xdsClientPoolFactory.xdsClientReturned).isTrue();
  }

  @Test
  public void createFilters_overrideCompatibilityCheck() {
    // Verify ExtAuthzFilter's distinct override class is recognized by provider identity.
    FilterRegistry defaultRegistry = FilterRegistry.getDefaultRegistry();
    ExtAuthzFilter.ExtAuthzFilterConfig extAuthzTop =
        new ExtAuthzFilter.ExtAuthzFilterConfig(null);
    ExtAuthzFilter.ExtAuthzFilterConfigOverride extAuthzOverride =
        new ExtAuthzFilter.ExtAuthzFilterConfigOverride();
    FaultConfig foreignFault = FaultConfig.create(null, null, null);
    assertThat(Filter.isCompatibleOverride(extAuthzTop, extAuthzOverride, defaultRegistry))
        .isTrue();
    assertThat(Filter.isCompatibleOverride(extAuthzTop, foreignFault, defaultRegistry))
        .isFalse();

    String primaryTypeUrl = "type.googleapis.com/grpc.test.ClientMultiPrimary";
    String overrideTypeUrl = "type.googleapis.com/grpc.test.ClientMultiOverride";
    String foreignTypeUrl = "type.googleapis.com/grpc.test.ClientForeign";
    ClientLifecycleFilterProvider multiProvider =
        new ClientLifecycleFilterProvider(primaryTypeUrl, overrideTypeUrl);
    ClientLifecycleFilterProvider foreignProvider =
        new ClientLifecycleFilterProvider(foreignTypeUrl);

    FilterRegistry registry = FilterRegistry.newRegistry()
        .register(multiProvider, foreignProvider, ROUTER_FILTER_PROVIDER);
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
        syncContext, scheduler, xdsClientPoolFactory, mockRandom, registry, rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();

    FilterConfig vhostOverride = new DistinctClientOverrideConfig(overrideTypeUrl, "vhost-ov");
    FilterConfig routeOverride = new DistinctClientOverrideConfig(overrideTypeUrl, "route-ov");
    FilterConfig weightOverride = new DistinctClientOverrideConfig(overrideTypeUrl, "weight-ov");
    FilterConfig foreignOverride = new ClientLifecycleFilterConfig(foreignTypeUrl, "foreign-ov");

    Route routeVhostOnly = Route.forAction(
        RouteMatch.withPathExactOnly("/svc/r1"),
        RouteAction.forCluster(cluster1, NO_HASH_POLICIES, null, null, false),
        NO_FILTER_OVERRIDES);
    Route routeCompatibleOverride = Route.forAction(
        RouteMatch.withPathExactOnly("/svc/r2"),
        RouteAction.forCluster(cluster1, NO_HASH_POLICIES, null, null, false),
        ImmutableMap.of("f1", routeOverride));
    Route routeWeightedCompatible = Route.forAction(
        RouteMatch.withPathExactOnly("/svc/r3"),
        RouteAction.forWeightedClusters(
            ImmutableList.of(
                ClusterWeight.create(cluster1, 100, ImmutableMap.of("f1", weightOverride))),
            NO_HASH_POLICIES, null, null, false),
        ImmutableMap.of("f1", routeOverride));
    Route routeWeightedForeign = Route.forAction(
        RouteMatch.withPathExactOnly("/svc/r4"),
        RouteAction.forWeightedClusters(
            ImmutableList.of(
                ClusterWeight.create(cluster1, 100, ImmutableMap.of("f1", foreignOverride))),
            NO_HASH_POLICIES, null, null, false),
        ImmutableMap.of("f1", routeOverride));

    VirtualHost vhost = VirtualHost.create(
        "vhost-compat",
        ImmutableList.of(expectedLdsResourceName),
        ImmutableList.of(
            routeVhostOnly, routeCompatibleOverride, routeWeightedCompatible, routeWeightedForeign),
        ImmutableMap.of("f1", vhostOverride));

    xdsClient.deliverLdsUpdateWithFilters(vhost, ImmutableList.of(
        new NamedFilterConfig("f1", new ClientLifecycleFilterConfig(primaryTypeUrl, "base")),
        new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG)));
    createAndDeliverClusterUpdates(xdsClient, cluster1);

    assertThat(multiProvider.instances).hasSize(1);
    ClientLifecycleFilter filter = multiProvider.instances.get(0);
    assertThat(filter.seenBuildOverrides)
        .containsExactly(vhostOverride, routeOverride, weightOverride, null).inOrder();
  }

  @Test
  public void clientBuildContext_invalidatedAfterNormalReturnAndThrow() {
    String parentType = "type.googleapis.com/grpc.test.CtxParent";
    String childType = "type.googleapis.com/grpc.test.CtxChild";
    ClientLifecycleFilterProvider parentProvider = new ClientLifecycleFilterProvider(parentType);
    ClientLifecycleFilterProvider childProvider = new ClientLifecycleFilterProvider(childType);

    NamedFilterConfig childCfg =
        new NamedFilterConfig("child", new ClientLifecycleFilterConfig(childType, "child"));
    NamedFilterConfig routerCfg =
        new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG);

    AtomicReference<ClientBuildContext> normalParentCtx = new AtomicReference<>();
    AtomicReference<ClientBuildContext> normalChildCtx = new AtomicReference<>();
    AtomicReference<ClientBuildContext> throwingChildCtx = new AtomicReference<>();
    AtomicBoolean childThrows = new AtomicBoolean();
    RuntimeException childBoom = new RuntimeException("child boom");

    childProvider.onBuild = (ctx, override) -> {
      assertThat(ctx.scheduler()).isSameInstanceAs(scheduler);
      if (childThrows.get()) {
        throwingChildCtx.set(ctx);
        throw childBoom;
      }
      normalChildCtx.set(ctx);
      return Filter.NOOP_CLIENT_INTERCEPTOR;
    };

    parentProvider.onBuild = (ctx, override) -> {
      normalParentCtx.set(ctx);
      assertThat(ctx.scheduler()).isSameInstanceAs(scheduler);

      // Nested child normal return: child context is invalidated immediately on return, while
      // parent context remains open.
      childThrows.set(false);
      ClientInterceptor nested = ctx.buildNestedInterceptor(childCfg);
      assertThat(nested).isNotNull();
      assertClientBuildContextInvalidated(normalChildCtx.get(), childCfg);
      assertThat(ctx.scheduler()).isSameInstanceAs(scheduler);

      // Nested child throw: child context is still invalidated in finally, while parent context
      // remains open if parent catches the exception.
      childThrows.set(true);
      RuntimeException caught =
          assertThrows(RuntimeException.class, () -> ctx.buildNestedInterceptor(childCfg));
      assertThat(caught).isSameInstanceAs(childBoom);
      assertClientBuildContextInvalidated(throwingChildCtx.get(), childCfg);
      assertThat(ctx.scheduler()).isSameInstanceAs(scheduler);

      childThrows.set(false);
      return ctx.buildNestedInterceptorChain(ImmutableList.of(childCfg));
    };

    FilterRegistry registry = FilterRegistry.newRegistry()
        .register(parentProvider, childProvider, ROUTER_FILTER_PROVIDER);
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
        syncContext, scheduler, xdsClientPoolFactory, mockRandom, registry, rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();

    ImmutableList<NamedFilterConfig> filters = ImmutableList.of(
        new NamedFilterConfig("parent", new ClientLifecycleFilterConfig(parentType, "base")),
        childCfg,
        routerCfg);
    xdsClient.deliverLdsUpdateWithFilters(filterStateTestVhost(), filters);
    createAndDeliverClusterUpdates(xdsClient, cluster1);

    assertThat(normalParentCtx.get()).isNotNull();
    assertClientBuildContextInvalidated(normalParentCtx.get(), childCfg);

    // Top-level filter throws from buildClientInterceptor: context must still be invalidated.
    AtomicReference<ClientBuildContext> throwingParentCtx = new AtomicReference<>();
    RuntimeException parentBoom = new RuntimeException("parent boom");
    parentProvider.onBuild = (ctx, override) -> {
      throwingParentCtx.set(ctx);
      assertThat(ctx.scheduler()).isSameInstanceAs(scheduler);
      throw parentBoom;
    };
    ImmutableList<NamedFilterConfig> updatedFilters = ImmutableList.of(
        new NamedFilterConfig("parent", new ClientLifecycleFilterConfig(parentType, "throw")),
        childCfg,
        routerCfg);
    AssertionError thrown = assertThrows(
        AssertionError.class,
        () -> xdsClient.deliverLdsUpdateWithFilters(filterStateTestVhost(), updatedFilters));
    assertThat(thrown.getCause()).isSameInstanceAs(parentBoom);
    assertThat(throwingParentCtx.get()).isNotNull();
    assertClientBuildContextInvalidated(throwingParentCtx.get(), childCfg);
  }

  private static void assertClientBuildContextInvalidated(
      ClientBuildContext ctx, NamedFilterConfig nestedCfg) {
    assertThrows(IllegalStateException.class, ctx::scheduler);
    assertThrows(IllegalStateException.class, ctx::requireRequestPayloadAccess);
    assertThrows(IllegalStateException.class, ctx::requireResponsePayloadAccess);
    assertThrows(IllegalStateException.class, () -> ctx.buildNestedInterceptor(nestedCfg));
    assertThrows(
        IllegalStateException.class,
        () -> ctx.buildNestedInterceptorChain(ImmutableList.of(nestedCfg)));
  }

  private static final class ClientLifecycleFilterConfig implements FilterConfig {
    private final String typeUrl;
    final String label;

    ClientLifecycleFilterConfig(String typeUrl, String label) {
      this.typeUrl = typeUrl;
      this.label = label;
    }

    @Override
    public String typeUrl() {
      return typeUrl;
    }
  }

  private static final class DistinctClientOverrideConfig implements FilterConfig {
    private final String typeUrl;
    private final String label;

    DistinctClientOverrideConfig(String typeUrl, String label) {
      this.typeUrl = typeUrl;
      this.label = label;
    }

    @Override
    public String typeUrl() {
      return typeUrl;
    }

    @Override
    public String toString() {
      return "DistinctClientOverrideConfig{" + label + "}";
    }
  }

  private static final class ClientLifecycleFilter implements Filter {
    final AtomicInteger closedCount = new AtomicInteger();
    final List<FilterConfig> seenBuildOverrides = new ArrayList<>();
    private final ClientLifecycleFilterProvider provider;

    ClientLifecycleFilter(ClientLifecycleFilterProvider provider) {
      this.provider = provider;
    }

    @Nullable
    @Override
    public ClientInterceptor buildClientInterceptor(
        FilterConfig config,
        @Nullable FilterConfig overrideConfig,
        ClientBuildContext context) {
      if (provider.onBuild != null) {
        return provider.onBuild.apply(context, config);
      }
      if (provider.throwOnOverrideLabel != null
          && overrideConfig instanceof ClientLifecycleFilterConfig
          && provider.throwOnOverrideLabel.equals(
              ((ClientLifecycleFilterConfig) overrideConfig).label)) {
        throw provider.buildException;
      }
      seenBuildOverrides.add(overrideConfig);
      return new ClientInterceptor() {
        @Override
        public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
            MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
          return next.newCall(method, callOptions);
        }
      };
    }

    @Override
    public void close() {
      closedCount.incrementAndGet();
      if (provider.onClose != null) {
        provider.onClose.accept(this);
      }
    }
  }

  private static final class ClientLifecycleFilterProvider implements Filter.Provider {
    private final String[] typeUrls;
    final List<ClientLifecycleFilter> instances = new ArrayList<>();
    @Nullable RuntimeException throwOnNewInstance;
    @Nullable String throwOnOverrideLabel;
    @Nullable RuntimeException buildException;
    @Nullable Consumer<ClientLifecycleFilter> onClose;
    @Nullable BiFunction<ClientBuildContext, FilterConfig, ClientInterceptor> onBuild;

    ClientLifecycleFilterProvider(String... typeUrls) {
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
    public Filter newInstance(FilterContext context) {
      if (throwOnNewInstance != null) {
        throw throwOnNewInstance;
      }
      ClientLifecycleFilter filter = new ClientLifecycleFilter(this);
      instances.add(filter);
      return filter;
    }

    @Override
    public io.grpc.xds.ConfigOrError<ClientLifecycleFilterConfig> parseFilterConfig(
        Message rawProtoMessage, FilterConfigParseContext context) {
      return io.grpc.xds.ConfigOrError.fromConfig(
          new ClientLifecycleFilterConfig(typeUrls[0], "parsed"));
    }

    @Override
    public io.grpc.xds.ConfigOrError<ClientLifecycleFilterConfig> parseFilterConfigOverride(
        Message rawProtoMessage, FilterConfigParseContext context) {
      return io.grpc.xds.ConfigOrError.fromConfig(
          new ClientLifecycleFilterConfig(typeUrls[0], "parsed-override"));
    }
  }

  private StatefulFilter.Provider filterStateTestSetupResolver() {
    return filterStateTestSetupResolver(false, false);
  }

  private StatefulFilter.Provider filterStateTestSetupResolver(
      boolean requiresRequestPayloadAccess, boolean requiresResponsePayloadAccess) {
    StatefulFilter.Provider statefulFilterProvider =
        new StatefulFilter.Provider(requiresRequestPayloadAccess, requiresResponsePayloadAccess);
    FilterRegistry filterRegistry = FilterRegistry.newRegistry()
        .register(statefulFilterProvider, ROUTER_FILTER_PROVIDER);
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
        syncContext, scheduler, xdsClientPoolFactory, mockRandom, filterRegistry, rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    return statefulFilterProvider;
  }

  private ImmutableList<NamedFilterConfig> filterStateTestConfigs(String... names) {
    ImmutableList.Builder<NamedFilterConfig> result = ImmutableList.builder();
    for (String name : names) {
      result.add(new NamedFilterConfig(name, new StatefulFilter.Config(name)));
    }
    result.add(new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG));
    return result.build();
  }

  private Route filterStateTestRoute(ImmutableMap<String, FilterConfig> perRouteOverrides) {
    // Standard basic route for filterState tests.
    return Route.forAction(
        RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
        RouteAction.forCluster(cluster1, NO_HASH_POLICIES, null, null, true),
        perRouteOverrides);
  }

  private VirtualHost filterStateTestVhost() {
    return filterStateTestVhost(NO_FILTER_OVERRIDES);
  }

  private VirtualHost filterStateTestVhost(ImmutableMap<String, FilterConfig> perRouteOverrides) {
    return VirtualHost.create(
        "stateful-vhost",
        ImmutableList.of(expectedLdsResourceName),
        ImmutableList.of(filterStateTestRoute(perRouteOverrides)),
        NO_FILTER_OVERRIDES);
  }

  // End filter state tests.

  @SuppressWarnings("unchecked")
  private void assertEmptyResolutionResult(String resource) {
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    assertThat(result.getAddressesOrError().getValue()).isEmpty();
    assertThat((Map<String, ?>) result.getServiceConfig().getConfig()).isEmpty();
    InternalConfigSelector configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    Result configResult = configSelector.selectConfig(
        newPickSubchannelArgs(call1.methodDescriptor, new Metadata(), CallOptions.DEFAULT));
    assertThat(configResult.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
    assertThat(configResult.getStatus().getDescription()).contains(resource);
  }

  private void assertClusterResolutionResult(CallInfo call, String expectedCluster) {
    verify(mockListener, atLeast(1)).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    InternalConfigSelector configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    assertCallSelectClusterResult(call, configSelector, expectedCluster, null);
  }

  private void assertCallSelectClusterResult(
      CallInfo call, InternalConfigSelector configSelector, String expectedCluster,
      @Nullable Double expectedTimeoutSec) {
    Result result = configSelector.selectConfig(
        newPickSubchannelArgs(call.methodDescriptor, new Metadata(), CallOptions.DEFAULT));
    assertThat(result.getStatus().isOk()).isTrue();
    ClientInterceptor interceptor = result.getInterceptor();
    ClientCall<Void, Void> clientCall = interceptor.interceptCall(
        call.methodDescriptor, CallOptions.DEFAULT, channel);
    clientCall.start(new NoopClientCallListener<>(), new Metadata());
    assertThat(testCall.callOptions.getOption(XdsNameResolver.CLUSTER_SELECTION_KEY))
        .isEqualTo("cluster:" + expectedCluster);
    XdsConfig xdsConfig =
        testCall.callOptions.getOption(XdsNameResolver.XDS_CONFIG_CALL_OPTION_KEY);
    assertThat(xdsConfig).isNotNull();
    assertThat(xdsConfig.getClusters()).containsKey(expectedCluster); // Without "cluster:" prefix
    @SuppressWarnings("unchecked")
    Map<String, ?> config = (Map<String, ?>) result.getConfig();
    if (expectedTimeoutSec != null) {
      // Verify the raw service config contains a single method config for method with the
      // specified timeout.
      List<Map<String, ?>> rawMethodConfigs =
          JsonUtil.getListOfObjects(config, "methodConfig");
      Map<String, ?> methodConfig = Iterables.getOnlyElement(rawMethodConfigs);
      List<Map<String, ?>> methods = JsonUtil.getListOfObjects(methodConfig, "name");
      assertThat(Iterables.getOnlyElement(methods)).isEmpty();
      assertThat(JsonUtil.getString(methodConfig, "timeout")).isEqualTo(expectedTimeoutSec + "s");
    } else {
      assertThat(config).isEmpty();
    }
  }

  private void assertCallSelectRlsPluginResult(
      CallInfo call, InternalConfigSelector configSelector, String expectedPluginName,
      Double expectedTimeoutSec) {
    Result result = configSelector.selectConfig(
        newPickSubchannelArgs(call.methodDescriptor, new Metadata(), CallOptions.DEFAULT));
    assertThat(result.getStatus().isOk()).isTrue();
    ClientInterceptor interceptor = result.getInterceptor();
    ClientCall<Void, Void> clientCall = interceptor.interceptCall(
        call.methodDescriptor, CallOptions.DEFAULT, channel);
    clientCall.start(new NoopClientCallListener<>(), new Metadata());
    assertThat(testCall.callOptions.getOption(XdsNameResolver.CLUSTER_SELECTION_KEY))
        .isEqualTo("cluster_specifier_plugin:" + expectedPluginName);
    @SuppressWarnings("unchecked")
    Map<String, ?> config = (Map<String, ?>) result.getConfig();
    List<Map<String, ?>> rawMethodConfigs =
        JsonUtil.getListOfObjects(config, "methodConfig");
    Map<String, ?> methodConfig = Iterables.getOnlyElement(rawMethodConfigs);
    List<Map<String, ?>> methods = JsonUtil.getListOfObjects(methodConfig, "name");
    assertThat(Iterables.getOnlyElement(methods)).isEmpty();
    assertThat(JsonUtil.getString(methodConfig, "timeout")).isEqualTo(expectedTimeoutSec + "s");
  }

  @SuppressWarnings("unchecked")
  private InternalConfigSelector resolveToClusters() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdate(
        Arrays.asList(
            Route.forAction(
                RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
                RouteAction.forCluster(
                    cluster1, Collections.emptyList(), TimeUnit.SECONDS.toNanos(15L),
                    null, false),
                ImmutableMap.of()),
            Route.forAction(
                RouteMatch.withPathExactOnly(call2.getFullMethodNameForPath()),
                RouteAction.forCluster(
                    cluster2, Collections.emptyList(), TimeUnit.SECONDS.toNanos(15L),
                    null, false),
                ImmutableMap.of())));
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    assertThat(result.getAddressesOrError().getValue()).isEmpty();
    assertServiceConfigForLoadBalancingConfig(
        Arrays.asList(cluster1, cluster2), (Map<String, ?>) result.getServiceConfig().getConfig());
    assertThat(result.getAttributes().get(XdsAttributes.XDS_CLIENT)).isNotNull();
    assertThat(result.getAttributes().get(XdsAttributes.CALL_COUNTER_PROVIDER)).isNotNull();
    return result.getAttributes().get(InternalConfigSelector.KEY);
  }

  private static void assertServiceConfigForLoadBalancingConfig(
      List<String> clusters, ResolutionResult result) {
    @SuppressWarnings("unchecked")
    Map<String, ?> config = (Map<String, ?>) result.getServiceConfig().getConfig();
    assertServiceConfigForLoadBalancingConfig(clusters, config);
  }

  /**
   * Verifies the raw service config contains an xDS load balancing config for the given clusters.
   */
  private static void assertServiceConfigForLoadBalancingConfig(
      List<String> clusters, Map<String, ?> actualServiceConfig) {
    List<Map<String, ?>> rawLbConfigs =
        JsonUtil.getListOfObjects(actualServiceConfig, "loadBalancingConfig");
    Map<String, ?> lbConfig = Iterables.getOnlyElement(rawLbConfigs);
    assertThat(lbConfig.keySet()).containsExactly("cluster_manager_experimental");
    Map<String, ?> clusterManagerLbConfig =
        JsonUtil.getObject(lbConfig, "cluster_manager_experimental");
    Map<String, ?> clusterManagerChildLbPolicies =
        JsonUtil.getObject(clusterManagerLbConfig, "childPolicy");
    List<String> expectedChildLbClusterNames = new ArrayList<>(clusters.size());
    for (String cluster : clusters) {
      expectedChildLbClusterNames.add("cluster:" + cluster);
    }
    assertThat(clusterManagerChildLbPolicies.keySet())
        .containsExactlyElementsIn(expectedChildLbClusterNames);
    for (int i = 0; i < clusters.size(); i++) {
      Map<String, ?> childLbConfig =
          JsonUtil.getObject(clusterManagerChildLbPolicies, expectedChildLbClusterNames.get(i));
      assertThat(childLbConfig.keySet()).containsExactly("lbPolicy");
      List<Map<String, ?>> childLbConfigValues =
          JsonUtil.getListOfObjects(childLbConfig, "lbPolicy");
      Map<String, ?> cdsLbPolicy = Iterables.getOnlyElement(childLbConfigValues);
      assertThat(cdsLbPolicy.keySet()).containsExactly("cds_experimental");
      assertThat(JsonUtil.getObject(cdsLbPolicy, "cds_experimental"))
          .containsExactly("cluster", clusters.get(i));
    }
  }

  @Test
  public void generateServiceConfig_forClusterManagerLoadBalancingConfig() throws IOException {
    Route route1 = Route.forAction(
        RouteMatch.withPathExactOnly("HelloService/hi"),
        RouteAction.forCluster(
            "cluster-foo", Collections.emptyList(), TimeUnit.SECONDS.toNanos(15L), null, false),
        ImmutableMap.of());
    Route route2 = Route.forAction(
        RouteMatch.withPathExactOnly("HelloService/hello"),
        RouteAction.forWeightedClusters(
            ImmutableList.of(
                ClusterWeight.create("cluster-bar", 50, ImmutableMap.of()),
                ClusterWeight.create("cluster-baz", 50, ImmutableMap.of())),
            ImmutableList.of(),
            TimeUnit.SECONDS.toNanos(15L),
            null, false),
        ImmutableMap.of());
    Map<String, ?> rlsConfig = ImmutableMap.of("lookupService", "rls.bigtable.google.com");
    Route route3 = Route.forAction(
        RouteMatch.withPathExactOnly("HelloService/greetings"),
        RouteAction.forClusterSpecifierPlugin(
            NamedPluginConfig.create("plugin-foo", RlsPluginConfig.create(rlsConfig)),
            Collections.emptyList(),
            TimeUnit.SECONDS.toNanos(20L),
            null, false),
        ImmutableMap.of());

    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    xdsClient.deliverLdsUpdateForRdsName(RDS_RESOURCE_NAME);
    VirtualHost virtualHost =
        VirtualHost.create("virtualhost", Collections.singletonList(AUTHORITY),
            ImmutableList.of(route1, route2, route3),
            ImmutableMap.of());
    xdsClient.deliverRdsUpdate(RDS_RESOURCE_NAME, Collections.singletonList(virtualHost));
    createAndDeliverClusterUpdates(xdsClient, "cluster-foo", "cluster-bar", "cluster-baz");

    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    String expectedServiceConfigJson =
        "{\n"
            + "  \"loadBalancingConfig\": [{\n"
            + "    \"cluster_manager_experimental\": {\n"
            + "      \"childPolicy\": {\n"
            + "        \"cluster:cluster-foo\": {\n"
            + "          \"lbPolicy\": [{\n"
            + "            \"cds_experimental\": {\n"
            + "              \"cluster\": \"cluster-foo\"\n"
            + "            }\n"
            + "          }]\n"
            + "        },\n"
            + "        \"cluster:cluster-bar\": {\n"
            + "          \"lbPolicy\": [{\n"
            + "            \"cds_experimental\": {\n"
            + "              \"cluster\": \"cluster-bar\"\n"
            + "            }\n"
            + "          }]\n"
            + "        },\n"
            + "        \"cluster:cluster-baz\": {\n"
            + "          \"lbPolicy\": [{\n"
            + "            \"cds_experimental\": {\n"
            + "              \"cluster\": \"cluster-baz\"\n"
            + "            }\n"
            + "          }]\n"
            + "        },\n"
            + "        \"cluster_specifier_plugin:plugin-foo\": {\n"
            + "          \"lbPolicy\": [{\n"
            + "            \"rls_experimental\": {\n"
            + "              \"routeLookupConfig\": {\n"
            + "                \"lookupService\": \"rls.bigtable.google.com\"\n"
            + "              },\n"
            + "              \"childPolicy\": [\n"
            + "                {\"cds_experimental\": {\n"
            + "                  \"is_dynamic\": true\n"
            + "                }}\n"
            + "              ],\n"
            + "              \"childPolicyConfigTargetFieldName\": \"cluster\"\n"
            + "            }\n"
            + "          }]\n"
            + "        }\n"
            + "      }\n"
            + "    }\n"
            + "  }]\n"
            + "}";
    assertThat(resolutionResultCaptor.getValue().getServiceConfig().getConfig())
        .isEqualTo(JsonParser.parse(expectedServiceConfigJson));
  }

  @SuppressWarnings("unchecked")
  @Test
  public void generateServiceConfig_forPerMethodConfig() throws IOException {
    long timeoutNano = TimeUnit.SECONDS.toNanos(1L) + 1L; // 1.0000000001s
    RetryPolicy retryPolicy = RetryPolicy.create(
        4, ImmutableList.of(Code.UNAVAILABLE, Code.CANCELLED), Durations.fromMillis(100),
        Durations.fromMillis(200), null);
    RetryPolicy retryPolicyWithEmptyStatusCodes = RetryPolicy.create(
        4, ImmutableList.of(), Durations.fromMillis(100), Durations.fromMillis(200), null);

    // timeout only
    String expectedServiceConfigJson = "{\n"
        + "  \"methodConfig\": [{\n"
        + "    \"name\": [ {} ],\n"
        + "    \"timeout\": \"1.000000001s\"\n"
        + "  }]\n"
        + "}";
    Map<String, ?> expectedServiceConfig =
        (Map<String, ?>) JsonParser.parse(expectedServiceConfigJson);
    assertThat(XdsNameResolver.generateServiceConfigWithMethodConfig(timeoutNano, null))
        .isEqualTo(expectedServiceConfig);

    // timeout and retry with empty retriable status codes
    assertThat(XdsNameResolver.generateServiceConfigWithMethodConfig(
        timeoutNano, retryPolicyWithEmptyStatusCodes))
        .isEqualTo(expectedServiceConfig);

    // retry only
    expectedServiceConfigJson = "{\n"
        + "  \"methodConfig\": [{\n"
        + "    \"name\": [ {} ],\n"
        + "    \"retryPolicy\": {\n"
        + "      \"maxAttempts\" : 4,\n"
        + "      \"initialBackoff\": \"0.100s\",\n"
        + "      \"maxBackoff\": \"0.200s\",\n"
        + "      \"backoffMultiplier\": 2,\n"
        + "      \"retryableStatusCodes\": [\n"
        + "        \"UNAVAILABLE\", \"CANCELLED\"\n"
        + "      ]\n"
        + "    }\n"
        + "  }]\n"
        + "}";
    expectedServiceConfig =
        (Map<String, ?>) JsonParser.parse(expectedServiceConfigJson);
    assertThat(XdsNameResolver.generateServiceConfigWithMethodConfig(null, retryPolicy))
        .isEqualTo(expectedServiceConfig);

    // timeout and retry
    expectedServiceConfigJson = "{\n"
        + "  \"methodConfig\": [{\n"
        + "    \"name\": [ {} ],\n"
        + "    \"retryPolicy\": {\n"
        + "      \"maxAttempts\" : 4,\n"
        + "      \"initialBackoff\": \"0.100s\",\n"
        + "      \"maxBackoff\": \"0.200s\",\n"
        + "      \"backoffMultiplier\": 2,\n"
        + "      \"retryableStatusCodes\": [\n"
        + "        \"UNAVAILABLE\", \"CANCELLED\"\n"
        + "      ]\n"
        + "    },\n"
        + "    \"timeout\": \"1.000000001s\"\n"
        + "  }]\n"
        + "}";
    expectedServiceConfig =
        (Map<String, ?>) JsonParser.parse(expectedServiceConfigJson);
    assertThat(XdsNameResolver.generateServiceConfigWithMethodConfig(timeoutNano, retryPolicy))
        .isEqualTo(expectedServiceConfig);

    // no timeout and no retry
    expectedServiceConfigJson = "{}";
    expectedServiceConfig =
        (Map<String, ?>) JsonParser.parse(expectedServiceConfigJson);
    assertThat(XdsNameResolver.generateServiceConfigWithMethodConfig(null, null))
        .isEqualTo(expectedServiceConfig);

    // retry with emtry retriable status codes only
    assertThat(XdsNameResolver.generateServiceConfigWithMethodConfig(
        null, retryPolicyWithEmptyStatusCodes))
        .isEqualTo(expectedServiceConfig);
  }

  @Test
  public void matchHostName_exactlyMatch() {
    String pattern = "foo.googleapis.com";
    assertThat(XdsNameResolver.matchHostName("bar.googleapis.com", pattern)).isFalse();
    assertThat(XdsNameResolver.matchHostName("fo.googleapis.com", pattern)).isFalse();
    assertThat(XdsNameResolver.matchHostName("oo.googleapis.com", pattern)).isFalse();
    assertThat(XdsNameResolver.matchHostName("googleapis.com", pattern)).isFalse();
    assertThat(XdsNameResolver.matchHostName("foo.googleapis", pattern)).isFalse();
    assertThat(XdsNameResolver.matchHostName("foo.googleapis.com", pattern)).isTrue();
  }

  @Test
  public void matchHostName_prefixWildcard() {
    String pattern = "*.foo.googleapis.com";
    assertThat(XdsNameResolver.matchHostName("foo.googleapis.com", pattern)).isFalse();
    assertThat(XdsNameResolver.matchHostName("bar-baz.foo.googleapis", pattern)).isFalse();
    assertThat(XdsNameResolver.matchHostName("bar.foo.googleapis.com", pattern)).isTrue();
    pattern = "*-bar.foo.googleapis.com";
    assertThat(XdsNameResolver.matchHostName("bar.foo.googleapis.com", pattern)).isFalse();
    assertThat(XdsNameResolver.matchHostName("baz-bar.foo.googleapis", pattern)).isFalse();
    assertThat(XdsNameResolver.matchHostName("-bar.foo.googleapis.com", pattern)).isFalse();
    assertThat(XdsNameResolver.matchHostName("baz-bar.foo.googleapis.com", pattern))
        .isTrue();
  }

  @Test
  public void matchHostName_postfixWildCard() {
    String pattern = "foo.*";
    assertThat(XdsNameResolver.matchHostName("bar.googleapis.com", pattern)).isFalse();
    assertThat(XdsNameResolver.matchHostName("bar.foo.googleapis.com", pattern)).isFalse();
    assertThat(XdsNameResolver.matchHostName("foo.googleapis.com", pattern)).isTrue();
    assertThat(XdsNameResolver.matchHostName("foo.com", pattern)).isTrue();
    pattern = "foo-*";
    assertThat(XdsNameResolver.matchHostName("bar-.googleapis.com", pattern)).isFalse();
    assertThat(XdsNameResolver.matchHostName("foo.googleapis.com", pattern)).isFalse();
    assertThat(XdsNameResolver.matchHostName("foo.googleapis.com", pattern)).isFalse();
    assertThat(XdsNameResolver.matchHostName("foo-", pattern)).isFalse();
    assertThat(XdsNameResolver.matchHostName("foo-bar.com", pattern)).isTrue();
    assertThat(XdsNameResolver.matchHostName("foo-.com", pattern)).isTrue();
    assertThat(XdsNameResolver.matchHostName("foo-bar", pattern)).isTrue();
  }

  @Test
  public void resolved_faultAbortInLdsUpdate() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    when(mockRandom.nextInt(1000_000)).thenReturn(500_000); // 50%

    // header abort, header abort rate = 60 %
    FaultConfig httpFilterFaultConfig = FaultConfig.create(
        null,
        FaultAbort.forHeader(FaultConfig.FractionalPercent.perHundred(70)),
        null);
    xdsClient.deliverLdsUpdateWithFaultInjection(cluster1, httpFilterFaultConfig, null, null, null);
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    InternalConfigSelector configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    // no header abort key provided in metadata, rpc should succeed
    ClientCall.Listener<Void> observer = startNewCall(TestMethodDescriptors.voidMethod(),
        configSelector, Collections.emptyMap(), CallOptions.DEFAULT);
    verifyRpcSucceeded(observer);
    // header abort http status key provided, rpc should fail
    observer = startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        ImmutableMap.of(HEADER_ABORT_HTTP_STATUS_KEY.name(), "404",
            HEADER_ABORT_PERCENTAGE_KEY.name(), "60"), CallOptions.DEFAULT);
    verifyRpcFailed(
        observer,
        Status.UNIMPLEMENTED.withDescription(
            "RPC terminated due to fault injection: HTTP status code 404"));
    // header abort grpc status key provided, rpc should fail
    observer = startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        ImmutableMap.of(HEADER_ABORT_GRPC_STATUS_KEY.name(),
            String.valueOf(Status.UNAUTHENTICATED.getCode().value()),
            HEADER_ABORT_PERCENTAGE_KEY.name(), "60"), CallOptions.DEFAULT);
    verifyRpcFailed(
        observer, Status.UNAUTHENTICATED.withDescription("RPC terminated due to fault injection"));
    // header abort, both http and grpc code keys provided, rpc should fail with http code
    observer = startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        ImmutableMap.of(HEADER_ABORT_HTTP_STATUS_KEY.name(), "404",
            HEADER_ABORT_GRPC_STATUS_KEY.name(),
            String.valueOf(Status.UNAUTHENTICATED.getCode().value()),
            HEADER_ABORT_PERCENTAGE_KEY.name(), "60"), CallOptions.DEFAULT);
    verifyRpcFailed(
        observer,
        Status.UNIMPLEMENTED.withDescription(
            "RPC terminated due to fault injection: HTTP status code 404"));

    // header abort, no header rate, fix rate = 60 %
    httpFilterFaultConfig = FaultConfig.create(
        null,
        FaultAbort.forHeader(FaultConfig.FractionalPercent.perMillion(600_000)),
        null);
    xdsClient.deliverLdsUpdateWithFaultInjection(cluster1, httpFilterFaultConfig, null, null, null);
    verify(mockListener, times(2)).onResult2(resolutionResultCaptor.capture());
    result = resolutionResultCaptor.getValue();
    configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    observer = startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        ImmutableMap.of(HEADER_ABORT_HTTP_STATUS_KEY.name(), "404"), CallOptions.DEFAULT);
    verifyRpcFailed(
        observer,
        Status.UNIMPLEMENTED.withDescription(
            "RPC terminated due to fault injection: HTTP status code 404"));

    // header abort, no header rate, fix rate = 0
    httpFilterFaultConfig = FaultConfig.create(
        null,
        FaultAbort.forHeader(FaultConfig.FractionalPercent.perMillion(0)),
        null);
    xdsClient.deliverLdsUpdateWithFaultInjection(cluster1, httpFilterFaultConfig, null, null, null);
    verify(mockListener, times(3)).onResult2(resolutionResultCaptor.capture());
    result = resolutionResultCaptor.getValue();
    configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    observer = startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        ImmutableMap.of(HEADER_ABORT_HTTP_STATUS_KEY.name(), "404"), CallOptions.DEFAULT);
    verifyRpcSucceeded(observer);

    // fixed abort, fix rate = 60%
    httpFilterFaultConfig = FaultConfig.create(
        null,
        FaultAbort.forStatus(
            Status.UNAUTHENTICATED.withDescription("unauthenticated"),
            FaultConfig.FractionalPercent.perMillion(600_000)),
        null);
    xdsClient.deliverLdsUpdateWithFaultInjection(cluster1, httpFilterFaultConfig, null, null, null);
    verify(mockListener, times(4)).onResult2(resolutionResultCaptor.capture());
    result = resolutionResultCaptor.getValue();
    configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    observer = startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        Collections.emptyMap(), CallOptions.DEFAULT);
    verifyRpcFailed(
        observer,
        Status.UNAUTHENTICATED.withDescription(
            "RPC terminated due to fault injection: unauthenticated"));

    // fixed abort, fix rate = 40%
    httpFilterFaultConfig = FaultConfig.create(
        null,
        FaultAbort.forStatus(
            Status.UNAUTHENTICATED.withDescription("unauthenticated"),
            FaultConfig.FractionalPercent.perMillion(400_000)),
        null);
    xdsClient.deliverLdsUpdateWithFaultInjection(cluster1, httpFilterFaultConfig, null, null, null);
    verify(mockListener, times(5)).onResult2(resolutionResultCaptor.capture());
    result = resolutionResultCaptor.getValue();
    configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    observer = startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        Collections.emptyMap(), CallOptions.DEFAULT);
    verifyRpcSucceeded(observer);
  }

  @Test
  public void resolved_faultDelayInLdsUpdate() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    when(mockRandom.nextInt(1000_000)).thenReturn(500_000); // 50%

    // header delay, header delay rate = 60 %
    FaultConfig httpFilterFaultConfig = FaultConfig.create(
        FaultDelay.forHeader(FaultConfig.FractionalPercent.perHundred(70)), null, null);
    xdsClient.deliverLdsUpdateWithFaultInjection(cluster1, httpFilterFaultConfig, null, null, null);
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    InternalConfigSelector configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    // no header delay key provided in metadata, rpc should succeed immediately
    ClientCall.Listener<Void> observer = startNewCall(TestMethodDescriptors.voidMethod(),
        configSelector, Collections.emptyMap(), CallOptions.DEFAULT);
    verifyRpcSucceeded(observer);
    // header delay key provided, rpc should be delayed
    observer = startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        ImmutableMap.of(HEADER_DELAY_KEY.name(), "1000", HEADER_DELAY_PERCENTAGE_KEY.name(), "60"),
        CallOptions.DEFAULT);
    verifyRpcDelayed(observer, TimeUnit.MILLISECONDS.toNanos(1000));

    // header delay, no header rate, fix rate = 60 %
    httpFilterFaultConfig = FaultConfig.create(
        FaultDelay.forHeader(FaultConfig.FractionalPercent.perMillion(600_000)), null, null);
    xdsClient.deliverLdsUpdateWithFaultInjection(cluster1, httpFilterFaultConfig, null, null, null);
    verify(mockListener, times(2)).onResult2(resolutionResultCaptor.capture());
    result = resolutionResultCaptor.getValue();
    configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    observer = startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        ImmutableMap.of(HEADER_DELAY_KEY.name(), "1000"), CallOptions.DEFAULT);
    verifyRpcDelayed(observer, TimeUnit.MILLISECONDS.toNanos(1000));

    // header delay, no header rate, fix rate = 0
    httpFilterFaultConfig = FaultConfig.create(
        FaultDelay.forHeader(FaultConfig.FractionalPercent.perMillion(0)), null, null);
    xdsClient.deliverLdsUpdateWithFaultInjection(cluster1, httpFilterFaultConfig, null, null, null);
    verify(mockListener, times(3)).onResult2(resolutionResultCaptor.capture());
    result = resolutionResultCaptor.getValue();
    configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    observer = startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        ImmutableMap.of(HEADER_DELAY_KEY.name(), "1000"), CallOptions.DEFAULT);
    verifyRpcSucceeded(observer);

    // fixed delay, fix rate = 60%
    httpFilterFaultConfig = FaultConfig.create(
        FaultDelay.forFixedDelay(5000L, FaultConfig.FractionalPercent.perMillion(600_000)),
        null,
        null);
    xdsClient.deliverLdsUpdateWithFaultInjection(cluster1, httpFilterFaultConfig, null, null, null);
    verify(mockListener, times(4)).onResult2(resolutionResultCaptor.capture());
    result = resolutionResultCaptor.getValue();
    configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    observer = startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        Collections.emptyMap(), CallOptions.DEFAULT);
    verifyRpcDelayed(observer, 5000L);

    // fixed delay, fix rate = 40%
    httpFilterFaultConfig = FaultConfig.create(
        FaultDelay.forFixedDelay(5000L, FaultConfig.FractionalPercent.perMillion(400_000)),
        null,
        null);
    xdsClient.deliverLdsUpdateWithFaultInjection(cluster1, httpFilterFaultConfig, null, null, null);
    verify(mockListener, times(5)).onResult2(resolutionResultCaptor.capture());
    result = resolutionResultCaptor.getValue();
    configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    observer = startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        Collections.emptyMap(), CallOptions.DEFAULT);
    verifyRpcSucceeded(observer);
  }

  @Test
  public void resolved_faultDelayWithMaxActiveStreamsInLdsUpdate() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    when(mockRandom.nextInt(1000_000)).thenReturn(500_000); // 50%

    FaultConfig httpFilterFaultConfig = FaultConfig.create(
        FaultDelay.forFixedDelay(5000L, FaultConfig.FractionalPercent.perMillion(1000_000)),
        null,
        /* maxActiveFaults= */ 1);
    xdsClient.deliverLdsUpdateWithFaultInjection(cluster1, httpFilterFaultConfig, null, null, null);
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    InternalConfigSelector configSelector = result.getAttributes().get(InternalConfigSelector.KEY);

    // Send two calls, then the first call should delayed and the second call should not be delayed
    // because maxActiveFaults is exceeded.
    ClientCall.Listener<Void> observer1 = startNewCall(TestMethodDescriptors.voidMethod(),
        configSelector, Collections.emptyMap(), CallOptions.DEFAULT);
    assertThat(testCall).isNull();
    ClientCall.Listener<Void> observer2 = startNewCall(TestMethodDescriptors.voidMethod(),
        configSelector, Collections.emptyMap(), CallOptions.DEFAULT);
    verifyRpcSucceeded(observer2);
    verifyRpcDelayed(observer1, 5000L);
    // Once all calls are finished, new call should be delayed.
    ClientCall.Listener<Void> observer3 = startNewCall(TestMethodDescriptors.voidMethod(),
        configSelector, Collections.emptyMap(), CallOptions.DEFAULT);
    verifyRpcDelayed(observer3, 5000L);
  }

  @Test
  public void resolved_faultDelayInLdsUpdate_callWithEarlyDeadline() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    when(mockRandom.nextInt(1000_000)).thenReturn(500_000); // 50%

    FaultConfig httpFilterFaultConfig = FaultConfig.create(
        FaultDelay.forFixedDelay(5000L, FaultConfig.FractionalPercent.perMillion(1000_000)),
        null,
        null);
    xdsClient.deliverLdsUpdateWithFaultInjection(cluster1, httpFilterFaultConfig, null, null, null);
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    InternalConfigSelector configSelector = result.getAttributes().get(InternalConfigSelector.KEY);

    Deadline.Ticker fakeTicker = new Deadline.Ticker() {
      @Override
      public long nanoTime() {
        return fakeClock.getTicker().read();
      }
    };
    ClientCall.Listener<Void> observer = startNewCall(TestMethodDescriptors.voidMethod(),
        configSelector, Collections.emptyMap(), CallOptions.DEFAULT.withDeadline(
            Deadline.after(4000, TimeUnit.NANOSECONDS, fakeTicker)));
    assertThat(testCall).isNull();
    verifyRpcDelayedThenAborted(observer, 4000L, Status.DEADLINE_EXCEEDED.withDescription(
        "Deadline exceeded after up to 5000 ns of fault-injected delay:"
        + " Deadline CallOptions was exceeded after 0.000004000s waiting for httpfault_filter"));
  }

  @Test
  public void resolved_faultAbortAndDelayInLdsUpdateInLdsUpdate() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    when(mockRandom.nextInt(1000_000)).thenReturn(500_000); // 50%

    FaultConfig httpFilterFaultConfig = FaultConfig.create(
        FaultDelay.forFixedDelay(5000L, FaultConfig.FractionalPercent.perMillion(1000_000)),
        FaultAbort.forStatus(
            Status.UNAUTHENTICATED.withDescription("unauthenticated"),
            FaultConfig.FractionalPercent.perMillion(1000_000)),
        null);
    xdsClient.deliverLdsUpdateWithFaultInjection(cluster1, httpFilterFaultConfig, null, null, null);
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    InternalConfigSelector configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    ClientCall.Listener<Void> observer = startNewCall(TestMethodDescriptors.voidMethod(),
        configSelector, Collections.emptyMap(), CallOptions.DEFAULT);
    verifyRpcDelayedThenAborted(
        observer, 5000L,
        Status.UNAUTHENTICATED.withDescription(
            "RPC terminated due to fault injection: unauthenticated"));
  }

  @Test
  public void resolved_faultConfigOverrideInLdsUpdate() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    when(mockRandom.nextInt(1000_000)).thenReturn(500_000); // 50%

    FaultConfig httpFilterFaultConfig = FaultConfig.create(
        null,
        FaultAbort.forStatus(
            Status.UNAUTHENTICATED, FaultConfig.FractionalPercent.perMillion(1000_000)),
        null);
    // VirtualHost fault config override
    FaultConfig virtualHostFaultConfig = FaultConfig.create(
        null,
        FaultAbort.forStatus(Status.INTERNAL, FaultConfig.FractionalPercent.perMillion(1000_000)),
        null);
    xdsClient.deliverLdsUpdateWithFaultInjection(
        cluster1, httpFilterFaultConfig, virtualHostFaultConfig, null, null);
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    InternalConfigSelector configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    ClientCall.Listener<Void> observer = startNewCall(TestMethodDescriptors.voidMethod(),
        configSelector, Collections.emptyMap(), CallOptions.DEFAULT);
    verifyRpcFailed(
        observer, Status.INTERNAL.withDescription("RPC terminated due to fault injection"));

    // Route fault config override
    FaultConfig routeFaultConfig = FaultConfig.create(
        null,
        FaultAbort.forStatus(Status.UNKNOWN, FaultConfig.FractionalPercent.perMillion(1000_000)),
        null);
    xdsClient.deliverLdsUpdateWithFaultInjection(
        cluster1, httpFilterFaultConfig, virtualHostFaultConfig, routeFaultConfig, null);
    verify(mockListener, times(2)).onResult2(resolutionResultCaptor.capture());
    result = resolutionResultCaptor.getValue();
    configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    observer = startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        Collections.emptyMap(), CallOptions.DEFAULT);
    verifyRpcFailed(
        observer, Status.UNKNOWN.withDescription("RPC terminated due to fault injection"));

    // WeightedCluster fault config override
    FaultConfig weightedClusterFaultConfig = FaultConfig.create(
        null,
        FaultAbort.forStatus(
            Status.UNAVAILABLE, FaultConfig.FractionalPercent.perMillion(1000_000)),
        null);
    xdsClient.deliverLdsUpdateWithFaultInjection(
        cluster1, httpFilterFaultConfig, virtualHostFaultConfig, routeFaultConfig,
        weightedClusterFaultConfig);
    verify(mockListener, times(3)).onResult2(resolutionResultCaptor.capture());
    result = resolutionResultCaptor.getValue();
    configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    observer = startNewCall(TestMethodDescriptors.voidMethod(), configSelector,
        Collections.emptyMap(), CallOptions.DEFAULT);
    verifyRpcFailed(
        observer, Status.UNAVAILABLE.withDescription("RPC terminated due to fault injection"));
  }

  @Test
  public void resolved_faultConfigOverrideInLdsAndInRdsUpdate() {
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    when(mockRandom.nextInt(1000_000)).thenReturn(500_000); // 50%

    FaultConfig httpFilterFaultConfig = FaultConfig.create(
        null,
        FaultAbort.forStatus(
            Status.UNAUTHENTICATED, FaultConfig.FractionalPercent.perMillion(1000_000)),
        null);
    xdsClient.deliverLdsUpdateForRdsNameWithFaultInjection(
        RDS_RESOURCE_NAME, httpFilterFaultConfig);

    // Route fault config override
    FaultConfig routeFaultConfig = FaultConfig.create(
        null,
        FaultAbort.forStatus(Status.UNKNOWN, FaultConfig.FractionalPercent.perMillion(1000_000)),
        null);
    xdsClient.deliverRdsUpdateWithFaultInjection(RDS_RESOURCE_NAME, null, routeFaultConfig, null);
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    ResolutionResult result = resolutionResultCaptor.getValue();
    InternalConfigSelector configSelector = result.getAttributes().get(InternalConfigSelector.KEY);
    ClientCall.Listener<Void> observer = startNewCall(TestMethodDescriptors.voidMethod(),
        configSelector, Collections.emptyMap(), CallOptions.DEFAULT);
    verifyRpcFailed(
        observer, Status.UNKNOWN.withDescription("RPC terminated due to fault injection"));
  }

  private <ReqT, RespT> ClientCall.Listener<RespT> startNewCall(
      MethodDescriptor<ReqT, RespT> method, InternalConfigSelector selector,
      Map<String, String> headers, CallOptions callOptions) {
    Metadata metadata = new Metadata();
    for (String key : headers.keySet()) {
      metadata.put(Metadata.Key.of(key, Metadata.ASCII_STRING_MARSHALLER), headers.get(key));
    }
    @SuppressWarnings("unchecked")
    ClientCall.Listener<RespT> listener = mock(ClientCall.Listener.class);
    Result result = selector.selectConfig(newPickSubchannelArgs(method, metadata, callOptions));
    ClientCall<ReqT, RespT> call = ClientInterceptors.intercept(channel,
        result.getInterceptor()).newCall(method, callOptions);
    call.start(listener, metadata);
    return listener;
  }

  private void verifyRpcSucceeded(ClientCall.Listener<Void> observer) {
    assertThat(testCall).isNotNull();
    testCall.deliverResponseHeaders();
    testCall.deliverCompleted();
    verify(observer).onClose(eq(Status.OK), any(Metadata.class));
    testCall = null;
  }

  private void verifyRpcFailed(
      ClientCall.Listener<Void> listener, Status expectedStatus) {
    verify(listener).onClose(errorCaptor.capture(), any(Metadata.class));
    assertThat(errorCaptor.getValue().getCode()).isEqualTo(expectedStatus.getCode());
    assertThat(errorCaptor.getValue().getDescription())
        .isEqualTo(expectedStatus.getDescription());
    assertThat(testCall).isNull();
  }

  private void verifyRpcDelayed(ClientCall.Listener<Void> observer, long expectedDelayNanos) {
    assertThat(testCall).isNull();
    verifyNoInteractions(observer);
    fakeClock.forwardNanos(expectedDelayNanos);
    verifyRpcSucceeded(observer);
  }

  private void verifyRpcDelayedThenAborted(
      ClientCall.Listener<Void> listener, long expectedDelayNanos, Status expectedStatus) {
    verifyNoInteractions(listener);
    fakeClock.forwardNanos(expectedDelayNanos);
    verifyRpcFailed(listener, expectedStatus);
  }

  private PickSubchannelArgs newPickSubchannelArgs(
      MethodDescriptor<?, ?> method, Metadata headers, CallOptions callOptions) {
    return new PickSubchannelArgsImpl(method, headers, callOptions, new PickDetailsConsumer() {});
  }

  private final class FakeXdsClientPoolFactory implements XdsClientPoolFactory {
    Set<String> targets = new HashSet<>();
    XdsClient xdsClient = new FakeXdsClient();
    ChannelConfigurator savedChannelConfigurator;
    boolean xdsClientReturned;

    @Override
    @Nullable
    public ObjectPool<XdsClient> get(String target) {
      throw new UnsupportedOperationException("Should not be called");
    }

    @Override
    public ObjectPool<XdsClient> getOrCreate(
        String target, BootstrapInfo bootstrapInfo, MetricRecorder metricRecorder) {
      targets.add(target);
      return new ObjectPool<XdsClient>() {
        @Override
        public XdsClient getObject() {
          return xdsClient;
        }

        @Override
        public XdsClient returnObject(Object object) {
          xdsClientReturned = true;
          return null;
        }
      };
    }

    @Override
    public ObjectPool<XdsClient> getOrCreate(
        String target, BootstrapInfo bootstrapInfo, MetricRecorder metricRecorder,
        ChannelConfigurator channelConfigurator) {
      targets.add(target);
      this.savedChannelConfigurator = channelConfigurator;
      return new ObjectPool<XdsClient>() {
        @Override
        public XdsClient getObject() {
          return xdsClient;
        }

        @Override
        public XdsClient returnObject(Object object) {
          xdsClientReturned = true;
          return null;
        }
      };
    }

    @Override
    public List<String> getTargets() {
      if (targets.isEmpty()) {
        List<String> targetList = new ArrayList<>();
        targetList.add(targetUri.toString());
        return targetList;
      }
      return new ArrayList<>(targets);
    }
  }

  private class FakeXdsClient extends XdsClient {
    // Should never be subscribing to more than one LDS and RDS resource at any point of time.
    private String ldsResource;  // should always be AUTHORITY
    private ResourceWatcher<LdsUpdate> ldsWatcher;
    private final Map<String, List<ResourceWatcher<RdsUpdate>>> rdsWatchers = new HashMap<>();
    private final Map<String, List<ResourceWatcher<CdsUpdate>>> cdsWatchers = new HashMap<>();
    private final Map<String, List<ResourceWatcher<EdsUpdate>>> edsWatchers = new HashMap<>();

    @Override
    public BootstrapInfo getBootstrapInfo() {
      return bootstrapInfo;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T extends ResourceUpdate> void watchXdsResource(XdsResourceType<T> resourceType,
        String resourceName,
        ResourceWatcher<T> watcher,
        Executor syncContext) {

      switch (resourceType.typeName()) {
        case "LDS":
          assertThat(ldsResource).isNull();
          assertThat(ldsWatcher).isNull();
          assertThat(resourceName).isEqualTo(expectedLdsResourceName);
          ldsResource = resourceName;
          ldsWatcher = (ResourceWatcher<LdsUpdate>) watcher;
          break;
        case "RDS":
          rdsWatchers.computeIfAbsent(resourceName, k -> new ArrayList<>())
              .add((ResourceWatcher<RdsUpdate>) watcher);
          break;
        case "CDS":
          cdsWatchers.computeIfAbsent(resourceName, k -> new ArrayList<>())
              .add((ResourceWatcher<CdsUpdate>) watcher);
          break;
        case "EDS":
          edsWatchers.computeIfAbsent(resourceName, k -> new ArrayList<>())
              .add((ResourceWatcher<EdsUpdate>) watcher);
          break;
        default:
      }
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T extends ResourceUpdate> void cancelXdsResourceWatch(XdsResourceType<T> type,
        String resourceName,
        ResourceWatcher<T> watcher) {
      switch (type.typeName()) {
        case "LDS":
          assertThat(ldsResource).isNotNull();
          assertThat(ldsWatcher).isNotNull();
          assertThat(resourceName).isEqualTo(expectedLdsResourceName);
          ldsResource = null;
          ldsWatcher = null;
          break;
        case "RDS":
          assertThat(rdsWatchers).containsKey(resourceName);
          assertThat(rdsWatchers.get(resourceName)).contains(watcher);
          rdsWatchers.get(resourceName).remove((ResourceWatcher<RdsUpdate>) watcher);
          if (rdsWatchers.get(resourceName).isEmpty()) {
            rdsWatchers.remove(resourceName);
          }
          break;
        case "CDS":
          assertThat(cdsWatchers).containsKey(resourceName);
          assertThat(cdsWatchers.get(resourceName)).contains(watcher);
          cdsWatchers.get(resourceName).remove((ResourceWatcher<CdsUpdate>) watcher);
          break;
        case "EDS":
          assertThat(edsWatchers).containsKey(resourceName);
          assertThat(edsWatchers.get(resourceName)).contains(watcher);
          edsWatchers.get(resourceName).remove((ResourceWatcher<EdsUpdate>) watcher);
          break;
        default:
      }
    }

    void deliverRdsAmbientError(String resourceName, Status status) {
      if (!rdsWatchers.containsKey(resourceName)) {
        return;
      }
      syncContext.execute(() -> {
        List<ResourceWatcher<RdsUpdate>> resourceWatchers =
            ImmutableList.copyOf(rdsWatchers.get(resourceName));
        resourceWatchers.forEach(w -> w.onAmbientError(status));
      });
    }

    void deliverLdsUpdateOnly(long httpMaxStreamDurationNano, List<VirtualHost> virtualHosts) {
      syncContext.execute(() -> {
        LdsUpdate ldsUpdate = LdsUpdate.forApiListener(HttpConnectionManager.forVirtualHosts(
            httpMaxStreamDurationNano, virtualHosts, null));
        ldsWatcher.onResourceChanged(StatusOr.fromValue(ldsUpdate));
      });
    }

    void deliverLdsUpdate(long httpMaxStreamDurationNano, List<VirtualHost> virtualHosts) {
      List<String> clusterNames = new ArrayList<>();
      for (VirtualHost vh : virtualHosts) {
        clusterNames.addAll(getClusterNames(vh.routes()));
      }

      syncContext.execute(() -> {
        LdsUpdate ldsUpdate = LdsUpdate.forApiListener(HttpConnectionManager.forVirtualHosts(
            httpMaxStreamDurationNano, virtualHosts, null));
        ldsWatcher.onResourceChanged(StatusOr.fromValue(ldsUpdate));
        createAndDeliverClusterUpdates(this, clusterNames.toArray(new String[0]));
      });
    }

    void deliverLdsUpdate(final List<Route> routes) {
      VirtualHost virtualHost =
          VirtualHost.create(
              "virtual-host", Collections.singletonList(expectedLdsResourceName), routes,
              ImmutableMap.of());
      List<String> clusterNames = getClusterNames(routes);

      syncContext.execute(() -> {
        LdsUpdate ldsUpdate = LdsUpdate.forApiListener(HttpConnectionManager.forVirtualHosts(
            0L, Collections.singletonList(virtualHost), null));
        ldsWatcher.onResourceChanged(StatusOr.fromValue(ldsUpdate));
        if (!clusterNames.isEmpty()) {
          createAndDeliverClusterUpdates(this, clusterNames.toArray(new String[0]));
        }
      });
    }

    void deliverLdsUpdateWithFilters(VirtualHost vhost, List<NamedFilterConfig> filterConfigs) {
      syncContext.execute(() -> {
        LdsUpdate ldsUpdate = LdsUpdate.forApiListener(HttpConnectionManager.forVirtualHosts(
            0L, Collections.singletonList(vhost), filterConfigs));
        ldsWatcher.onResourceChanged(StatusOr.fromValue(ldsUpdate));
      });
    }

    void deliverLdsUpdateWithFaultInjection(
        final String cluster,
        FaultConfig httpFilterFaultConfig,
        final FaultConfig virtualHostFaultConfig,
        final FaultConfig routeFaultConfig,
        final FaultConfig weightedClusterFaultConfig) {
      if (httpFilterFaultConfig == null) {
        httpFilterFaultConfig = FaultConfig.create(null, null, null);
      }
      List<NamedFilterConfig> filterChain = ImmutableList.of(
          new NamedFilterConfig(FAULT_FILTER_INSTANCE_NAME, httpFilterFaultConfig),
          new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG));
      ImmutableMap<String, FilterConfig> overrideConfig = weightedClusterFaultConfig == null
          ? ImmutableMap.of()
          : ImmutableMap.of(
              FAULT_FILTER_INSTANCE_NAME, weightedClusterFaultConfig);
      ClusterWeight clusterWeight =
          ClusterWeight.create(
              cluster, 100,
              overrideConfig);
      overrideConfig = routeFaultConfig == null
          ? ImmutableMap.of()
          : ImmutableMap.of(FAULT_FILTER_INSTANCE_NAME, routeFaultConfig);
      Route route = Route.forAction(
          RouteMatch.create(
              PathMatcher.fromPrefix("/", false), Collections.emptyList(), null),
          RouteAction.forWeightedClusters(
              Collections.singletonList(clusterWeight),
              Collections.emptyList(),
              null,
              null,
              false),
          overrideConfig);
      overrideConfig = virtualHostFaultConfig == null
          ? ImmutableMap.of()
          : ImmutableMap.of(
              FAULT_FILTER_INSTANCE_NAME, virtualHostFaultConfig);
      VirtualHost virtualHost = VirtualHost.create(
          "virtual-host",
          Collections.singletonList(expectedLdsResourceName),
          Collections.singletonList(route),
          overrideConfig);
      syncContext.execute(() -> {
        LdsUpdate ldsUpdate = LdsUpdate.forApiListener(HttpConnectionManager.forVirtualHosts(
            0L, Collections.singletonList(virtualHost), filterChain));
        ldsWatcher.onResourceChanged(StatusOr.fromValue(ldsUpdate));
        createAndDeliverClusterUpdates(this, cluster);
      });
    }

    void deliverLdsUpdateForRdsNameWithFaultInjection(
        final String rdsName, @Nullable FaultConfig httpFilterFaultConfig) {
      if (httpFilterFaultConfig == null) {
        httpFilterFaultConfig = FaultConfig.create(
            null, null, null);
      }
      ImmutableList<NamedFilterConfig> filterChain = ImmutableList.of(
          new NamedFilterConfig(FAULT_FILTER_INSTANCE_NAME, httpFilterFaultConfig),
          new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG));
      syncContext.execute(() -> {
        LdsUpdate ldsUpdate = LdsUpdate.forApiListener(HttpConnectionManager.forRdsName(
            0L, rdsName, filterChain));
        ldsWatcher.onResourceChanged(StatusOr.fromValue(ldsUpdate));
      });
    }

    void deliverLdsUpdateForRdsName(String rdsName) {
      deliverLdsUpdateForRdsNameWithFilters(rdsName, null);
    }

    void deliverLdsUpdateForRdsNameWithFilters(
        String rdsName,
        @Nullable List<NamedFilterConfig> filterConfigs) {
      syncContext.execute(() -> {
        LdsUpdate ldsUpdate = LdsUpdate.forApiListener(HttpConnectionManager.forRdsName(
            0, rdsName, filterConfigs));
        ldsWatcher.onResourceChanged(StatusOr.fromValue(ldsUpdate));
      });
    }

    void deliverLdsResourceDeletion() {
      Status status = Status.NOT_FOUND.withDescription(
          "Resource not found: " + expectedLdsResourceName);
      syncContext.execute(() -> {
        ldsWatcher.onAmbientError(status);
      });
    }

    void deliverLdsResourceNotFound() {
      Status notFoundStatus = Status.UNAVAILABLE.withDescription(
          "Resource not found: " + expectedLdsResourceName);
      syncContext.execute(() -> {
        if (ldsWatcher != null) {
          ldsWatcher.onResourceChanged(StatusOr.fromStatus(notFoundStatus));
        }
      });
    }

    private List<String> getClusterNames(List<Route> routes) {
      List<String> clusterNames = new ArrayList<>();
      for (Route r : routes) {
        if (r.routeAction() == null) {
          continue;
        }
        String cluster = r.routeAction().cluster();
        if (cluster != null) {
          clusterNames.add(cluster);
        } else {
          List<ClusterWeight> weightedClusters = r.routeAction().weightedClusters();
          if (weightedClusters == null) {
            continue;
          }
          for (ClusterWeight wc : weightedClusters) {
            clusterNames.add(wc.name());
          }
        }
      }

      return clusterNames;
    }

    void deliverRdsUpdateWithFaultInjection(
        String resourceName, @Nullable FaultConfig virtualHostFaultConfig,
        @Nullable FaultConfig routFaultConfig, @Nullable FaultConfig weightedClusterFaultConfig) {
      ImmutableMap<String, FilterConfig> overrideConfig = weightedClusterFaultConfig == null
          ? ImmutableMap.of()
          : ImmutableMap.of(
              FAULT_FILTER_INSTANCE_NAME, weightedClusterFaultConfig);
      ClusterWeight clusterWeight =
          ClusterWeight.create(cluster1, 100, overrideConfig);
      overrideConfig = routFaultConfig == null
          ? ImmutableMap.of()
          : ImmutableMap.of(FAULT_FILTER_INSTANCE_NAME, routFaultConfig);
      Route route = Route.forAction(
          RouteMatch.create(
              PathMatcher.fromPrefix("/", false), Collections.emptyList(), null),
          RouteAction.forWeightedClusters(
              Collections.singletonList(clusterWeight),
              Collections.emptyList(),
              null,
              null,
              false),
          overrideConfig);
      overrideConfig = virtualHostFaultConfig == null
          ? ImmutableMap.of()
          : ImmutableMap.of(
              FAULT_FILTER_INSTANCE_NAME, virtualHostFaultConfig);
      VirtualHost virtualHost = VirtualHost.create(
          "virtual-host",
          Collections.singletonList(expectedLdsResourceName),
          Collections.singletonList(route),
          overrideConfig);
      deliverRdsUpdate(resourceName, virtualHost);
      createAndDeliverClusterUpdates(this, cluster1);
    }

    void deliverRdsUpdate(String resourceName, List<VirtualHost> virtualHosts) {
      if (!rdsWatchers.containsKey(resourceName)) {
        return;
      }
      syncContext.execute(() -> {
        RdsUpdate update = new RdsUpdate(virtualHosts);
        List<ResourceWatcher<RdsUpdate>> resourceWatchers =
            ImmutableList.copyOf(rdsWatchers.get(resourceName));
        resourceWatchers.forEach(w -> w.onResourceChanged(StatusOr.fromValue(update)));
      });
    }

    void deliverRdsUpdate(String resourceName, VirtualHost virtualHost) {
      deliverRdsUpdate(resourceName, ImmutableList.of(virtualHost));
    }

    void deliverRdsResourceNotFound(String resourceName) {
      if (!rdsWatchers.containsKey(resourceName)) {
        return;
      }
      syncContext.execute(() -> {
        List<ResourceWatcher<RdsUpdate>> resourceWatchers =
            ImmutableList.copyOf(rdsWatchers.get(resourceName));
        Status status = Status.UNAVAILABLE.withDescription("Resource not found: " + resourceName);
        resourceWatchers.forEach(w -> w.onResourceChanged(StatusOr.fromStatus(status)));
      });
    }

    private void deliverCdsUpdate(String clusterName, CdsUpdate update) {
      if (!cdsWatchers.containsKey(clusterName)) {
        return;
      }
      syncContext.execute(() -> {
        List<ResourceWatcher<CdsUpdate>> resourceWatchers =
            ImmutableList.copyOf(cdsWatchers.get(clusterName));
        resourceWatchers.forEach(w -> w.onResourceChanged(StatusOr.fromValue(update)));
      });
    }

    private void deliverEdsUpdate(String name, EdsUpdate update) {
      syncContext.execute(() -> {
        if (!edsWatchers.containsKey(name)) {
          return;
        }
        List<ResourceWatcher<EdsUpdate>> resourceWatchers =
            ImmutableList.copyOf(edsWatchers.get(name));
        resourceWatchers.forEach(w -> w.onResourceChanged(StatusOr.fromValue(update)));
      });
    }


    void deliverError(final Status error) {
      if (ldsWatcher != null) {
        syncContext.execute(() -> {
          ldsWatcher.onResourceChanged(StatusOr.fromStatus(error));
        });
      }
      syncContext.execute(() -> {
        List<ResourceWatcher<RdsUpdate>> rdsCopy = rdsWatchers.values().stream()
            .flatMap(List::stream).collect(java.util.stream.Collectors.toList());
        List<ResourceWatcher<CdsUpdate>> cdsCopy = cdsWatchers.values().stream()
            .flatMap(List::stream).collect(java.util.stream.Collectors.toList());
        List<ResourceWatcher<EdsUpdate>> edsCopy = edsWatchers.values().stream()
            .flatMap(List::stream).collect(java.util.stream.Collectors.toList());
        rdsCopy.forEach(w -> w.onResourceChanged(StatusOr.fromStatus(error)));
        cdsCopy.forEach(w -> w.onResourceChanged(StatusOr.fromStatus(error)));
        edsCopy.forEach(w -> w.onResourceChanged(StatusOr.fromStatus(error)));
      });
    }
  }

  private static final class CallInfo {
    private final String service;
    private final String method;
    private final MethodDescriptor<Void, Void> methodDescriptor;

    private CallInfo(String service, String method) {
      this.service = service;
      this.method = method;
      methodDescriptor =
          MethodDescriptor.<Void, Void>newBuilder()
              .setType(MethodType.UNARY).setFullMethodName(service + "/" + method)
              .setRequestMarshaller(TestMethodDescriptors.voidMarshaller())
              .setResponseMarshaller(TestMethodDescriptors.voidMarshaller())
              .build();
    }

    private String getFullMethodNameForPath() {
      return "/" + service + "/" + method;
    }
  }

  private final class TestChannel extends Channel {

    @Override
    public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(
        MethodDescriptor<ReqT, RespT> methodDescriptor, CallOptions callOptions) {
      TestCall<ReqT, RespT> call = new TestCall<>(methodDescriptor, callOptions);
      testCall = call;
      return call;
    }

    @Override
    public String authority() {
      return "foo.authority";
    }
  }

  private static final class TestCall<ReqT, RespT> extends NoopClientCall<ReqT, RespT> {
    final MethodDescriptor<ReqT, RespT> methodDescriptor;
    // CallOptions actually received from the channel when the call is created.
    final CallOptions callOptions;
    ClientCall.Listener<RespT> listener;

    TestCall(MethodDescriptor<ReqT, RespT> methodDescriptor, CallOptions callOptions) {
      this.methodDescriptor = methodDescriptor;
      this.callOptions = callOptions;
    }

    @Override
    public void start(ClientCall.Listener<RespT> listener, Metadata headers) {
      this.listener = listener;
    }

    void deliverResponseHeaders() {
      listener.onHeaders(new Metadata());
    }

    void deliverCompleted() {
      listener.onClose(Status.OK, new Metadata());
    }

    void deliverErrorStatus() {
      listener.onClose(Status.UNAVAILABLE, new Metadata());
    }
  }

  @Test
  public void start_passesChannelConfiguratorToClientPoolFactory() {
    ChannelConfigurator channelConfigurator = builder -> { };

    // Build NameResolver.Args containing the channel configurator
    NameResolver.Args args = NameResolver.Args.newBuilder()
        .setDefaultPort(8080)
        .setProxyDetector(mock(ProxyDetector.class))
        .setSynchronizationContext(syncContext)
        .setServiceConfigParser(serviceConfigParser)
        .setChannelLogger(mock(ChannelLogger.class))
        .setChildChannelConfigurator(channelConfigurator)
        .build();

    XdsNameResolver resolver = new XdsNameResolver(
        targetUri,
        null, // targetAuthority (nullable)
        AUTHORITY, // name
        null, // overrideAuthority (nullable)
        serviceConfigParser,
        syncContext,
        scheduler,
        xdsClientPoolFactory,
        mockRandom,
        FilterRegistry.getDefaultRegistry(),
        rawBootstrap,
        metricRecorder,
        args);

    // Start the resolver
    resolver.start(mockListener);

    assertThat(xdsClientPoolFactory.savedChannelConfigurator).isSameInstanceAs(channelConfigurator);

    resolver.shutdown();
  }

  private static class StringMarshaller implements MethodDescriptor.Marshaller<String> {
    @Override
    public InputStream stream(String value) {
      return new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public String parse(InputStream stream) {
      try {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        int nRead;
        byte[] data = new byte[1024];
        while ((nRead = stream.read(data, 0, data.length)) != -1) {
          buffer.write(data, 0, nRead);
        }
        buffer.flush();
        return new String(buffer.toByteArray(), StandardCharsets.UTF_8);
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    }
  }

  private static final MethodDescriptor<String, String> METHOD_SAY_HELLO =
      MethodDescriptor.<String, String>newBuilder()
          .setType(MethodDescriptor.MethodType.UNARY)
          .setFullMethodName("test.TestService/SayHello")
          .setRequestMarshaller(new StringMarshaller())
          .setResponseMarshaller(new StringMarshaller())
          .build();

  @Test
  public void rawMessageClientInterceptor_unaryRpc() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    ServerServiceDefinition serviceDef = ServerServiceDefinition.builder("test.TestService")
        .addMethod(METHOD_SAY_HELLO, new ServerCallHandler<String, String>() {
          @Override
          public ServerCall.Listener<String> startCall(
              ServerCall<String, String> call, Metadata headers) {
            call.request(1);
            return new ServerCall.Listener<String>() {
              @Override
              public void onMessage(String message) {
                call.sendHeaders(new Metadata());
                call.sendMessage("Hello " + message);
                call.close(Status.OK, new Metadata());
              }
            };
          }
        }).build();

    grpcCleanup.register(InProcessServerBuilder.forName(serverName)
        .directExecutor()
        .addService(serviceDef)
        .build()
        .start());

    for (boolean interceptReq : new boolean[] {true, false}) {
      for (boolean interceptResp : new boolean[] {true, false}) {
        Channel channel = grpcCleanup.register(InProcessChannelBuilder.forName(serverName)
            .directExecutor()
            .intercept(new XdsNameResolver.RawMessageClientInterceptor(interceptReq, interceptResp))
            .build());

        String response = ClientCalls.blockingUnaryCall(
            channel, METHOD_SAY_HELLO, CallOptions.DEFAULT, "World");
        assertThat(response).isEqualTo("Hello World");
      }
    }
  }

  @Test
  public void rawMessageClientInterceptor_retriesPreservePayload() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    AtomicInteger attempts = new AtomicInteger();
    List<String> receivedMessages = new ArrayList<>();
    ServerServiceDefinition serviceDef = ServerServiceDefinition.builder("test.TestService")
        .addMethod(METHOD_SAY_HELLO, new ServerCallHandler<String, String>() {
          @Override
          public ServerCall.Listener<String> startCall(
              ServerCall<String, String> call, Metadata headers) {
            call.request(1);
            return new ServerCall.Listener<String>() {
              @Override
              public void onMessage(String message) {
                receivedMessages.add(message);
                if (attempts.incrementAndGet() == 1) {
                  call.close(Status.UNAVAILABLE.withDescription("transient error"), new Metadata());
                } else {
                  call.sendHeaders(new Metadata());
                  call.sendMessage("Hello " + message);
                  call.close(Status.OK, new Metadata());
                }
              }
            };
          }
        }).build();

    grpcCleanup.register(InProcessServerBuilder.forName(serverName)
        .directExecutor()
        .addService(serviceDef)
        .build()
        .start());

    Map<String, Object> retryPolicy = new HashMap<>();
    retryPolicy.put("maxAttempts", 2D);
    retryPolicy.put("initialBackoff", "0.01s");
    retryPolicy.put("maxBackoff", "0.1s");
    retryPolicy.put("backoffMultiplier", 1D);
    retryPolicy.put("retryableStatusCodes", ImmutableList.of("UNAVAILABLE"));

    Map<String, Object> methodConfig = new HashMap<>();
    Map<String, Object> name = new HashMap<>();
    name.put("service", "test.TestService");
    methodConfig.put("name", ImmutableList.of(name));
    methodConfig.put("retryPolicy", retryPolicy);

    Map<String, Object> serviceConfig = new HashMap<>();
    serviceConfig.put("methodConfig", ImmutableList.of(methodConfig));

    Channel channel = grpcCleanup.register(InProcessChannelBuilder.forName(serverName)
        .directExecutor()
        .enableRetry()
        .defaultServiceConfig(serviceConfig)
        .intercept(new XdsNameResolver.RawMessageClientInterceptor())
        .build());

    String response = ClientCalls.blockingUnaryCall(
        channel, METHOD_SAY_HELLO, CallOptions.DEFAULT, "World");
    assertThat(response).isEqualTo("Hello World");
    assertThat(attempts.get()).isEqualTo(2);
    assertThat(receivedMessages).containsExactly("World", "World");
  }

  @Test
  public void rawMessageClientInterceptor_sendMessageIoException_cancelsCall() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    ServerServiceDefinition serviceDef = ServerServiceDefinition.builder("test.TestService")
        .addMethod(METHOD_SAY_HELLO, new ServerCallHandler<String, String>() {
          @Override
          public ServerCall.Listener<String> startCall(
              ServerCall<String, String> call, Metadata headers) {
            call.request(1);
            return new ServerCall.Listener<String>() {};
          }
        }).build();

    grpcCleanup.register(InProcessServerBuilder.forName(serverName)
        .directExecutor()
        .addService(serviceDef)
        .build()
        .start());

    IOException ioException = new IOException("Simulated stream read error");
    MethodDescriptor<String, String> failingRequestMethod =
        METHOD_SAY_HELLO.toBuilder(
            new MethodDescriptor.Marshaller<String>() {
              @Override
              public InputStream stream(String value) {
                return new InputStream() {
                  @Override
                  public int read() throws IOException {
                    throw ioException;
                  }
                };
              }

              @Override
              public String parse(InputStream stream) {
                return new StringMarshaller().parse(stream);
              }
            },
            new StringMarshaller())
        .build();

    for (boolean interceptResp : new boolean[] {true, false}) {
      Channel interceptedChannel = grpcCleanup.register(InProcessChannelBuilder.forName(serverName)
          .directExecutor()
          .intercept(new XdsNameResolver.RawMessageClientInterceptor(true, interceptResp))
          .build());

      ClientCall<String, String> call =
          interceptedChannel.newCall(failingRequestMethod, CallOptions.DEFAULT);
      @SuppressWarnings("unchecked")
      ClientCall.Listener<String> listener = mock(ClientCall.Listener.class);
      call.start(listener, new Metadata());
      call.sendMessage("World");

      ArgumentCaptor<Status> statusCaptor = ArgumentCaptor.forClass(Status.class);
      verify(listener).onClose(statusCaptor.capture(), any(Metadata.class));
      Status status = statusCaptor.getValue();
      assertThat(status.getCode()).isEqualTo(Status.Code.CANCELLED);
      assertThat(status.getDescription())
          .isEqualTo("Failed to read message for raw message interceptor");
      assertThat(status.getCause()).isSameInstanceAs(ioException);
    }
  }

  @Test
  public void rawMessageClientInterceptor_filterDoesNotRequirePayloadAccess() {
    filterStateTestSetupResolver(false, false);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    VirtualHost vhost = filterStateTestVhost();

    xdsClient.deliverLdsUpdateWithFilters(vhost, filterStateTestConfigs(STATEFUL_1));
    createAndDeliverClusterUpdates(xdsClient, cluster1);

    // When filter does not require payload access, RawMessageClientInterceptor is not added.
    assertClusterResolutionResult(call1, cluster1);
    assertThat(testCall.methodDescriptor).isSameInstanceAs(call1.methodDescriptor);
  }

  @Test
  public void rawMessageClientInterceptor_filterRequiresRequestPayloadAccessOnly() {
    filterStateTestSetupResolver(true, false);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    VirtualHost vhost = filterStateTestVhost();

    xdsClient.deliverLdsUpdateWithFilters(vhost, filterStateTestConfigs(STATEFUL_1));
    createAndDeliverClusterUpdates(xdsClient, cluster1);

    assertClusterResolutionResult(call1, cluster1);
    assertThat(testCall.methodDescriptor.getRequestMarshaller())
        .isNotSameInstanceAs(call1.methodDescriptor.getRequestMarshaller());
    assertThat(testCall.methodDescriptor.getResponseMarshaller())
        .isSameInstanceAs(call1.methodDescriptor.getResponseMarshaller());
  }

  @Test
  public void rawMessageClientInterceptor_filterRequiresResponsePayloadAccessOnly() {
    filterStateTestSetupResolver(false, true);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    VirtualHost vhost = filterStateTestVhost();

    xdsClient.deliverLdsUpdateWithFilters(vhost, filterStateTestConfigs(STATEFUL_1));
    createAndDeliverClusterUpdates(xdsClient, cluster1);

    assertClusterResolutionResult(call1, cluster1);
    assertThat(testCall.methodDescriptor.getRequestMarshaller())
        .isSameInstanceAs(call1.methodDescriptor.getRequestMarshaller());
    assertThat(testCall.methodDescriptor.getResponseMarshaller())
        .isNotSameInstanceAs(call1.methodDescriptor.getResponseMarshaller());
  }

  @Test
  public void rawMessageClientInterceptor_filterRequiresBothPayloadAccess() {
    filterStateTestSetupResolver(true, true);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
    VirtualHost vhost = filterStateTestVhost();

    xdsClient.deliverLdsUpdateWithFilters(vhost, filterStateTestConfigs(STATEFUL_1));
    createAndDeliverClusterUpdates(xdsClient, cluster1);

    assertClusterResolutionResult(call1, cluster1);
    assertThat(testCall.methodDescriptor.getRequestMarshaller())
        .isNotSameInstanceAs(call1.methodDescriptor.getRequestMarshaller());
    assertThat(testCall.methodDescriptor.getResponseMarshaller())
        .isNotSameInstanceAs(call1.methodDescriptor.getResponseMarshaller());
  }

  @Test
  public void rawMessageClientInterceptor_nullInterceptorDoesNotMergePayloadFlags() {
    String parentType = "type.googleapis.com/grpc.test.PayloadParent";
    String childType = "type.googleapis.com/grpc.test.PayloadChild";
    ClientLifecycleFilterProvider parentProvider = new ClientLifecycleFilterProvider(parentType);
    ClientLifecycleFilterProvider childProvider = new ClientLifecycleFilterProvider(childType);

    NamedFilterConfig parentCfg =
        new NamedFilterConfig("parent", new ClientLifecycleFilterConfig(parentType, "p"));
    NamedFilterConfig routerCfg =
        new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG);

    FilterRegistry registry = FilterRegistry.newRegistry()
        .register(parentProvider, childProvider, ROUTER_FILTER_PROVIDER);
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
        syncContext, scheduler, xdsClientPoolFactory, mockRandom, registry, rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();

    // Case 1: Top-level filter sets both payload flags but returns null interceptor.
    AtomicInteger parentBuilds = new AtomicInteger();
    AtomicInteger childBuilds = new AtomicInteger();
    parentProvider.onBuild = (ctx, cfg) -> {
      parentBuilds.incrementAndGet();
      ctx.requireRequestPayloadAccess();
      ctx.requireResponsePayloadAccess();
      return null;
    };
    xdsClient.deliverLdsUpdateWithFilters(
        filterStateTestVhost(), ImmutableList.of(parentCfg, routerCfg));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    assertThat(parentBuilds.get()).isEqualTo(1);
    assertClusterResolutionResult(call1, cluster1);
    assertThat(testCall.methodDescriptor).isSameInstanceAs(call1.methodDescriptor);

    // Case 2: Nested child sets both payload flags and returns null, while parent returns non-null.
    // Top-level child config is a no-op so payload flags can only propagate via buildNested.
    NamedFilterConfig topChildNoopCfg =
        new NamedFilterConfig("child", new ClientLifecycleFilterConfig(childType, "top-noop"));
    NamedFilterConfig nestedChildNullCfg =
        new NamedFilterConfig("child", new ClientLifecycleFilterConfig(childType, "nested-null"));
    NamedFilterConfig nestedChildActiveCfg =
        new NamedFilterConfig("child", new ClientLifecycleFilterConfig(childType, "nested-active"));
    childProvider.onBuild = (ctx, cfg) -> {
      String label = ((ClientLifecycleFilterConfig) cfg).label;
      if ("top-noop".equals(label)) {
        return null;
      }
      childBuilds.incrementAndGet();
      ctx.requireRequestPayloadAccess();
      ctx.requireResponsePayloadAccess();
      return "nested-active".equals(label) ? Filter.NOOP_CLIENT_INTERCEPTOR : null;
    };
    parentProvider.onBuild = (ctx, cfg) -> {
      parentBuilds.incrementAndGet();
      assertThat(ctx.buildNestedInterceptor(nestedChildNullCfg)).isNull();
      return Filter.NOOP_CLIENT_INTERCEPTOR;
    };
    xdsClient.deliverLdsUpdateWithFilters(
        filterStateTestVhost(), ImmutableList.of(parentCfg, topChildNoopCfg, routerCfg));
    assertThat(parentBuilds.get()).isEqualTo(2);
    assertThat(childBuilds.get()).isEqualTo(1);
    assertClusterResolutionResult(call1, cluster1);
    assertThat(testCall.methodDescriptor).isSameInstanceAs(call1.methodDescriptor);

    // Case 3: Nested child sets both payload flags and returns non-null -> flags ARE merged!
    NamedFilterConfig parentCfg3 =
        new NamedFilterConfig("parent", new ClientLifecycleFilterConfig(parentType, "p3"));
    parentProvider.onBuild = (ctx, cfg) -> {
      parentBuilds.incrementAndGet();
      assertThat(ctx.buildNestedInterceptor(nestedChildActiveCfg)).isNotNull();
      return Filter.NOOP_CLIENT_INTERCEPTOR;
    };
    xdsClient.deliverLdsUpdateWithFilters(
        filterStateTestVhost(), ImmutableList.of(parentCfg3, topChildNoopCfg, routerCfg));
    assertThat(parentBuilds.get()).isEqualTo(3);
    assertThat(childBuilds.get()).isEqualTo(2);
    assertClusterResolutionResult(call1, cluster1);
    assertThat(testCall.methodDescriptor.getRequestMarshaller())
        .isNotSameInstanceAs(call1.methodDescriptor.getRequestMarshaller());
    assertThat(testCall.methodDescriptor.getResponseMarshaller())
        .isNotSameInstanceAs(call1.methodDescriptor.getResponseMarshaller());
  }

  @Test
  public void compositeFilter_wrongSideNestedFilter_notInstantiated_andMatchedFailsUnavailable() {
    String serverOnlyType = "type.googleapis.com/grpc.test.ServerOnlyFilter";
    AtomicInteger serverOnlyNewInstanceCount = new AtomicInteger();
    Filter.Provider serverOnlyProvider = new Filter.Provider() {
      @Override
      public String[] typeUrls() {
        return new String[] {serverOnlyType};
      }

      @Override
      public boolean isServerFilter() {
        return true;
      }

      @Override
      public Filter newInstance(FilterContext context) {
        serverOnlyNewInstanceCount.incrementAndGet();
        throw new AssertionError("Server-only filter must never be instantiated on client");
      }

      @Override
      public io.grpc.xds.ConfigOrError<FilterConfig> parseFilterConfig(
          Message rawProtoMessage, FilterConfigParseContext context) {
        return io.grpc.xds.ConfigOrError.fromConfig(() -> serverOnlyType);
      }

      @Override
      public io.grpc.xds.ConfigOrError<FilterConfig> parseFilterConfigOverride(
          Message rawProtoMessage, FilterConfigParseContext context) {
        return io.grpc.xds.ConfigOrError.fromConfig(() -> serverOnlyType);
      }
    };

    try (PropertyScope unused = withSystemProperty(COMPOSITE_FLAG, "true")) {
      StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();
      CompositeFilter.Provider compositeProvider = new CompositeFilter.Provider();
      FilterRegistry registry = FilterRegistry.newRegistry().register(
          compositeProvider, serverOnlyProvider, statefulProvider, ROUTER_FILTER_PROVIDER);

      Any serverOnlyAny = Any.newBuilder().setTypeUrl(serverOnlyType).build();
      Any statefulAny = Any.newBuilder().setTypeUrl(StatefulFilter.DEFAULT_TYPE_URL).build();

      CompositeFilterConfig topComposite = parseComposite(registry, compositeAny(matcherList(
          headerMatcher("x-case", "lds-wrong", execute("srv-lds", serverOnlyAny)),
          headerMatcher("x-case", "lds-chain", executeChain(
              statefulChild("sf-in-wrong-chain", StatefulFilter.DEFAULT_TYPE_URL),
              child("srv-chain", serverOnlyAny))),
          headerMatcher("x-case", "lds-zero", executeSampled("srv-zero", 0, serverOnlyAny)),
          headerMatcher("x-case", "lds-ok", execute("sf-good", statefulAny)))));
      CompositeFilterConfig rdsOverride =
          parseCompositeOverride(registry, perRouteAnyRunning(execute("srv-rds", serverOnlyAny)));
      CompositeFilterConfig weightOverride = parseCompositeOverride(registry,
          perRouteAnyRunning(executeChain(
              statefulChild("sf-wt-wrong", StatefulFilter.DEFAULT_TYPE_URL),
              child("srv-wt", serverOnlyAny))));

      resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
          syncContext, scheduler, xdsClientPoolFactory, mockRandom, registry, rawBootstrap,
          metricRecorder, nameResolverArgs);
      resolver.start(mockListener);
      FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();

      Route route1 = Route.forAction(
          RouteMatch.withPathExactOnly("/svc/r1"),
          RouteAction.forCluster(cluster1, NO_HASH_POLICIES, null, null, false),
          NO_FILTER_OVERRIDES);
      Route route2RdsOverride = Route.forAction(
          RouteMatch.withPathExactOnly("/svc/r2"),
          RouteAction.forCluster(cluster1, NO_HASH_POLICIES, null, null, false),
          ImmutableMap.of("comp", rdsOverride));
      Route route3WeightOverride = Route.forAction(
          RouteMatch.withPathExactOnly("/svc/r3"),
          RouteAction.forWeightedClusters(
              ImmutableList.of(ClusterWeight.create(
                  cluster1, 100, ImmutableMap.of("comp", weightOverride))),
              NO_HASH_POLICIES, null, null, false),
          NO_FILTER_OVERRIDES);
      VirtualHost vhost = VirtualHost.create(
          "vh-wrong-side",
          ImmutableList.of(expectedLdsResourceName),
          ImmutableList.of(route1, route2RdsOverride, route3WeightOverride),
          NO_FILTER_OVERRIDES);

      xdsClient.deliverLdsUpdateForRdsNameWithFilters(RDS_RESOURCE_NAME, ImmutableList.of(
          new NamedFilterConfig("comp", topComposite),
          new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG)));
      xdsClient.deliverRdsUpdate(RDS_RESOURCE_NAME, ImmutableList.of(vhost));
      createAndDeliverClusterUpdates(xdsClient, cluster1);

      // Wrong-side filter was never instantiated; only the valid client-side child was created.
      assertThat(serverOnlyNewInstanceCount.get()).isEqualTo(0);
      assertThat(statefulProvider.getAllInstances()).hasSize(1);

      verify(mockListener, atLeast(1)).onResult2(resolutionResultCaptor.capture());
      InternalConfigSelector selector =
          resolutionResultCaptor.getValue().getAttributes().get(InternalConfigSelector.KEY);
      MethodDescriptor<Void, Void> r1Method = TestMethodDescriptors.voidMethod().toBuilder()
          .setFullMethodName("svc/r1").build();
      MethodDescriptor<Void, Void> r2Method = TestMethodDescriptors.voidMethod().toBuilder()
          .setFullMethodName("svc/r2").build();
      MethodDescriptor<Void, Void> r3Method = TestMethodDescriptors.voidMethod().toBuilder()
          .setFullMethodName("svc/r3").build();

      // LDS wrong-side singleton -> UNAVAILABLE.
      verifyRpcFailed(
          startNewCall(r1Method, selector, ImmutableMap.of("x-case", "lds-wrong"),
              CallOptions.DEFAULT),
          Status.UNAVAILABLE.withDescription("Filter srv-lds is not supported on client side"));
      // LDS [supported, wrong-side] chain -> UNAVAILABLE.
      verifyRpcFailed(
          startNewCall(r1Method, selector, ImmutableMap.of("x-case", "lds-chain"),
              CallOptions.DEFAULT),
          Status.UNAVAILABLE.withDescription("Filter srv-chain is not supported on client side"));
      // LDS wrong-side with sample_percent=0 -> OK passthrough!
      verifyRpcSucceeded(
          startNewCall(r1Method, selector, ImmutableMap.of("x-case", "lds-zero"),
              CallOptions.DEFAULT));
      // LDS valid client child -> OK.
      verifyRpcSucceeded(
          startNewCall(r1Method, selector, ImmutableMap.of("x-case", "lds-ok"),
              CallOptions.DEFAULT));
      // RDS route override wrong-side -> UNAVAILABLE.
      verifyRpcFailed(
          startNewCall(r2Method, selector, Collections.emptyMap(), CallOptions.DEFAULT),
          Status.UNAVAILABLE.withDescription("Filter srv-rds is not supported on client side"));
      // Weighted-cluster override [supported, wrong-side] -> UNAVAILABLE.
      verifyRpcFailed(
          startNewCall(r3Method, selector, Collections.emptyMap(), CallOptions.DEFAULT),
          Status.UNAVAILABLE.withDescription("Filter srv-wt is not supported on client side"));

      assertThat(serverOnlyNewInstanceCount.get()).isEqualTo(0);
    }
  }

  @Test
  public void compositeFilter_nestedExternalProcessor_enablesRawMessageInterceptor() {
    try (PropertyScope compFlag = withSystemProperty(COMPOSITE_FLAG, "true");
        PropertyScope extProcFlag = withSystemProperty(EXT_PROC_FLAG, "true")) {
      String nullChildType = "type.googleapis.com/grpc.test.CompositeNullPayloadChild";
      ClientLifecycleFilterProvider nullChildProvider =
          new ClientLifecycleFilterProvider(nullChildType);
      AtomicInteger nullChildBuilds = new AtomicInteger();
      nullChildProvider.onBuild = (ctx, cfg) -> {
        nullChildBuilds.incrementAndGet();
        ctx.requireRequestPayloadAccess();
        ctx.requireResponsePayloadAccess();
        return null;
      };

      FilterRegistry registry = FilterRegistry.newRegistry().register(
          new CompositeFilter.Provider(),
          stubbedChannelExtProcProvider(),
          nullChildProvider,
          ROUTER_FILTER_PROVIDER);

      resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
          syncContext, scheduler, xdsClientPoolFactory, mockRandom, registry, rawBootstrap,
          metricRecorder, nameResolverArgs);
      resolver.start(mockListener);
      FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();
      NamedFilterConfig routerCfg =
          new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG);

      // 1. Real ExternalProcessorFilter with GRPC request+response body modes nested inside
      //    CompositeFilter enables RawMessageClientInterceptor for both marshallers (even when an
      //    RPC takes the skip branch, because RawMessageClientInterceptor wraps the route outside
      //    CompositeFilter before per-RPC matching runs).
      CompositeFilterConfig extProcBothCfg = parseComposite(registry, compositeAny(matcherList(
          skip(),
          headerMatcher("x-ep", "yes", execute("ep", extProcConfig(ProcessingMode.newBuilder()
              .setRequestBodyMode(ProcessingMode.BodySendMode.GRPC)
              .setResponseBodyMode(ProcessingMode.BodySendMode.GRPC)
              .setResponseTrailerMode(ProcessingMode.HeaderSendMode.SEND)
              .build()))))));
      xdsClient.deliverLdsUpdateWithFilters(filterStateTestVhost(), ImmutableList.of(
          new NamedFilterConfig("comp", extProcBothCfg), routerCfg));
      createAndDeliverClusterUpdates(xdsClient, cluster1);
      assertClusterResolutionResult(call1, cluster1);
      assertThat(testCall.methodDescriptor.getRequestMarshaller())
          .isNotSameInstanceAs(call1.methodDescriptor.getRequestMarshaller());
      assertThat(testCall.methodDescriptor.getResponseMarshaller())
          .isNotSameInstanceAs(call1.methodDescriptor.getResponseMarshaller());

      // 2. Real ExternalProcessorFilter with NONE body modes does NOT enable raw-message wrapper.
      CompositeFilterConfig extProcNoneCfg = parseComposite(registry, compositeAny(matcherList(
          skip(),
          headerMatcher("x-ep", "yes", execute("ep", extProcConfig(ProcessingMode.newBuilder()
              .setRequestBodyMode(ProcessingMode.BodySendMode.NONE)
              .setResponseBodyMode(ProcessingMode.BodySendMode.NONE)
              .build()))))));
      xdsClient.deliverLdsUpdateWithFilters(filterStateTestVhost(), ImmutableList.of(
          new NamedFilterConfig("comp", extProcNoneCfg), routerCfg));
      assertClusterResolutionResult(call1, cluster1);
      assertThat(testCall.methodDescriptor).isSameInstanceAs(call1.methodDescriptor);

      // 3. Nested child inside CompositeFilter that requests payload flags but returns null
      //    interceptor does NOT merge payload flags or enable RawMessageClientInterceptor.
      CompositeFilterConfig nullChildCfg = parseComposite(registry, compositeAnyRunning(
          execute("null-child", Any.newBuilder().setTypeUrl(nullChildType).build())));
      xdsClient.deliverLdsUpdateWithFilters(filterStateTestVhost(), ImmutableList.of(
          new NamedFilterConfig("comp", nullChildCfg), routerCfg));
      assertThat(nullChildBuilds.get()).isEqualTo(1);
      assertClusterResolutionResult(call1, cluster1);
      assertThat(testCall.methodDescriptor).isSameInstanceAs(call1.methodDescriptor);
    }
  }

  @Test
  public void compositeFilter_sameFilterStateKeyDistinctChildren_andLifecycle() {
    try (PropertyScope unused = withSystemProperty(COMPOSITE_FLAG, "true")) {
      StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();
      CompositeFilter.Provider compositeProvider = new CompositeFilter.Provider();
      FilterRegistry registry = FilterRegistry.newRegistry().register(
          compositeProvider,
          statefulProvider,
          new ExtAuthzFilter.Provider(),
          ROUTER_FILTER_PROVIDER);

      // Two branches in LDS AND an RDS override all nest a composite with the SAME filterStateKey
      // ("inner" + TYPE_URL_EXTENSION_WITH_MATCHER), each with a distinct StatefulFilter child.
      CompositeFilterConfig ldsComposite = parseComposite(registry, compositeAny(matcherList(
          headerMatcher("x-b", "1",
              execute("inner", compositeAnyRunning(executeStatefulChain(STATEFUL_1)))),
          headerMatcher("x-b", "2",
              execute("inner", compositeAnyRunning(executeStatefulChain(STATEFUL_2)))))));
      CompositeFilterConfig rdsOverride = parseCompositeOverride(registry,
          perRouteAnyRunning(
              execute("inner", compositeAnyRunning(executeStatefulChain("stateful_3")))));
      // Foreign composite override applied to an ExtAuthzFilter name must be ignored during
      // collectAllFilterConfigs (its nested StatefulFilter must NOT be created).
      CompositeFilterConfig foreignOverride = parseCompositeOverride(registry,
          perRouteAnyRunning(executeStatefulChain("never_created")));
      ExtAuthzFilter.ExtAuthzFilterConfig extAuthzCfg =
          new ExtAuthzFilter.ExtAuthzFilterConfig(null);
      ExtAuthzFilter.ExtAuthzFilterConfigOverride extAuthzOverride =
          new ExtAuthzFilter.ExtAuthzFilterConfigOverride();

      resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
          syncContext, scheduler, xdsClientPoolFactory, mockRandom, registry, rawBootstrap,
          metricRecorder, nameResolverArgs);
      resolver.start(mockListener);
      FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();

      Route route = Route.forAction(
          RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
          RouteAction.forCluster(cluster1, NO_HASH_POLICIES, null, null, false),
          ImmutableMap.of("comp", rdsOverride, "authz", extAuthzOverride));
      VirtualHost vhost1 = VirtualHost.create(
          "vh-same-key",
          ImmutableList.of(expectedLdsResourceName),
          ImmutableList.of(route),
          ImmutableMap.of("authz", foreignOverride));

      NamedFilterConfig routerCfg =
          new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG);
      xdsClient.deliverLdsUpdateWithFilters(vhost1, ImmutableList.of(
          new NamedFilterConfig("comp", ldsComposite),
          new NamedFilterConfig("authz", extAuthzCfg),
          routerCfg));
      createAndDeliverClusterUpdates(xdsClient, cluster1);

      // All 3 distinct transitive children instantiated; foreign override child NOT instantiated.
      assertThat(statefulProvider.getAllInstances()).hasSize(3);
      StatefulFilter child1 = statefulProvider.getInstance(0);
      StatefulFilter child2 = statefulProvider.getInstance(1);
      StatefulFilter child3 = statefulProvider.getInstance(2);
      assertThat(child1.isShutdown()).isFalse();
      assertThat(child2.isShutdown()).isFalse();
      assertThat(child3.isShutdown()).isFalse();

      // Update LDS to keep only STATEFUL_1 -> child2 and child3 closed post-swap, child1 survives.
      CompositeFilterConfig ldsKeep1 = parseComposite(registry, compositeAnyRunning(
          execute("inner", compositeAnyRunning(executeStatefulChain(STATEFUL_1)))));
      xdsClient.deliverLdsUpdateWithFilters(filterStateTestVhost(), ImmutableList.of(
          new NamedFilterConfig("comp", ldsKeep1), routerCfg));
      assertThat(statefulProvider.getAllInstances()).hasSize(3);
      assertThat(child1.isShutdown()).isFalse();
      assertThat(child2.isShutdown()).isTrue();
      assertThat(child3.isShutdown()).isTrue();

      // Resolver shutdown closes surviving nested child1.
      resolver.shutdown();
      assertThat(child1.isShutdown()).isTrue();
    }
  }

  @Test
  public void filterState_preCommitListenerOnResult2Throws_doesNotLeakNewlyCreatedFilters() {
    StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();
    FilterRegistry registry = FilterRegistry.newRegistry().register(
        statefulProvider, ROUTER_FILTER_PROVIDER);
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
        syncContext, scheduler, xdsClientPoolFactory, mockRandom, registry, rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();

    // Update 1: establish live routingConfig on cluster1 with STATEFUL_1.
    xdsClient.deliverLdsUpdateWithFilters(
        filterStateTestVhost(), filterStateTestConfigs(STATEFUL_1));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    assertThat(statefulProvider.getAllInstances()).hasSize(1);
    StatefulFilter filter1 = statefulProvider.getInstance(0);
    assertThat(filter1.isShutdown()).isFalse();

    // Pre-commit updateResolutionResult throw at XdsNameResolver.updateRoutes:
    // Adding cluster2 + STATEFUL_2 calls updateResolutionResult() BEFORE committing activeFilters.
    // If listener.onResult2() throws, STATEFUL_2 must be rolled back (not permanently leaked).
    RuntimeException listenerBoom = new RuntimeException("onResult2 boom pre-commit");
    when(mockListener.onResult2(any())).thenThrow(listenerBoom);
    Route routeCluster2 = Route.forAction(
        RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
        RouteAction.forCluster(cluster2, NO_HASH_POLICIES, null, null, true),
        NO_FILTER_OVERRIDES);
    VirtualHost vhostCluster2 = VirtualHost.create(
        "vhost-c2",
        ImmutableList.of(expectedLdsResourceName),
        ImmutableList.of(routeCluster2),
        NO_FILTER_OVERRIDES);
    xdsClient.deliverLdsUpdateWithFilters(
        vhostCluster2, filterStateTestConfigs(STATEFUL_1, STATEFUL_2));
    AssertionError err = assertThrows(
        AssertionError.class, () -> createAndDeliverClusterUpdates(xdsClient, cluster2));
    assertThat(err.getCause()).isSameInstanceAs(listenerBoom);
    assertThat(statefulProvider.getAllInstances()).hasSize(2);
    StatefulFilter filter2 = statefulProvider.getInstance(1);
    // Even after resolver.shutdown(), filter2 would stay unclosed if leaked.
    resolver.shutdown();
    assertThat(filter1.isShutdown()).isTrue();
    assertWithMessage("Newly created filter2 leaked when pre-commit listener.onResult2() threw")
        .that(filter2.isShutdown()).isTrue();
  }

  @Test
  public void filterState_postCommitListenerOnResult2Throws_doesNotLeakRemovedFilters() {
    StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();
    FilterRegistry registry = FilterRegistry.newRegistry().register(
        statefulProvider, ROUTER_FILTER_PROVIDER);
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
        syncContext, scheduler, xdsClientPoolFactory, mockRandom, registry, rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();

    // Update 1: establish live routingConfig on cluster1 with STATEFUL_1.
    xdsClient.deliverLdsUpdateWithFilters(
        filterStateTestVhost(), filterStateTestConfigs(STATEFUL_1));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    assertThat(statefulProvider.getAllInstances()).hasSize(1);
    StatefulFilter filter1 = statefulProvider.getInstance(0);
    assertThat(filter1.isShutdown()).isFalse();

    // Post-commit updateResolutionResult throw at XdsNameResolver.updateRoutes:
    // Removing STATEFUL_1 on the same cluster commits activeFilters (removing filter1) BEFORE
    // calling updateResolutionResult(). If listener.onResult2() throws, filter1 must still be
    // closed rather than permanently orphaned from both activeFilters and Filter.closeAll().
    RuntimeException listenerBoom = new RuntimeException("onResult2 boom post-commit");
    when(mockListener.onResult2(any())).thenThrow(listenerBoom);
    AssertionError err = assertThrows(AssertionError.class, () ->
        xdsClient.deliverLdsUpdateWithFilters(filterStateTestVhost(), filterStateTestConfigs()));
    assertThat(err.getCause()).isSameInstanceAs(listenerBoom);
    resolver.shutdown();
    assertWithMessage("Removed filter1 permanently leaked when post-commit onResult2() threw")
        .that(filter1.isShutdown()).isTrue();
  }

  @Test
  public void compositeFilter_sharedFilterStateKeyBetweenTopLevelAndNested_lifecycle() {
    try (PropertyScope unused = withSystemProperty(COMPOSITE_FLAG, "true")) {
      StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();
      FilterRegistry registry = FilterRegistry.newRegistry().register(
          new CompositeFilter.Provider(),
          statefulProvider,
          ROUTER_FILTER_PROVIDER);

      Any statefulAny = Any.newBuilder().setTypeUrl(StatefulFilter.DEFAULT_TYPE_URL).build();
      CompositeFilterConfig compositeWithShared = parseComposite(registry, compositeAnyRunning(
          execute(STATEFUL_1, statefulAny)));
      CompositeFilterConfig compositeSkip = parseComposite(registry, compositeAny(matcherList(
          headerMatcher("x-k", "1", skip()))));
      NamedFilterConfig routerCfg =
          new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG);

      resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
          syncContext, scheduler, xdsClientPoolFactory, mockRandom, registry, rawBootstrap,
          metricRecorder, nameResolverArgs);
      resolver.start(mockListener);
      FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();

      // 1. STATEFUL_1 referenced by BOTH top-level HCM and nested composite child -> 1 instance.
      xdsClient.deliverLdsUpdateWithFilters(filterStateTestVhost(), ImmutableList.of(
          new NamedFilterConfig(STATEFUL_1, new StatefulFilter.Config(STATEFUL_1)),
          new NamedFilterConfig("comp", compositeWithShared),
          routerCfg));
      createAndDeliverClusterUpdates(xdsClient, cluster1);
      assertThat(statefulProvider.getAllInstances()).hasSize(1);
      StatefulFilter shared = statefulProvider.getInstance(0);
      assertThat(shared.isShutdown()).isFalse();

      // 2. Remove nested reference while keeping top-level -> shared instance MUST stay alive.
      xdsClient.deliverLdsUpdateWithFilters(filterStateTestVhost(), ImmutableList.of(
          new NamedFilterConfig(STATEFUL_1, new StatefulFilter.Config(STATEFUL_1)),
          new NamedFilterConfig("comp", compositeSkip),
          routerCfg));
      assertThat(statefulProvider.getAllInstances()).hasSize(1);
      assertThat(shared.isShutdown()).isFalse();

      // 3. Re-add nested reference and remove top-level -> same shared instance MUST stay alive.
      xdsClient.deliverLdsUpdateWithFilters(filterStateTestVhost(), ImmutableList.of(
          new NamedFilterConfig("comp", compositeWithShared),
          routerCfg));
      assertThat(statefulProvider.getAllInstances()).hasSize(1);
      assertThat(shared.isShutdown()).isFalse();

      // 4. Remove remaining nested reference -> shared instance MUST now be closed.
      xdsClient.deliverLdsUpdateWithFilters(filterStateTestVhost(), ImmutableList.of(
          new NamedFilterConfig("comp", compositeSkip),
          routerCfg));
      assertThat(shared.isShutdown()).isTrue();
    }
  }

  @Test
  public void filterState_cleanUpRoutesListenerThrows_stillClosesActiveFilters() {
    StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();
    FilterRegistry registry = FilterRegistry.newRegistry().register(
        statefulProvider, ROUTER_FILTER_PROVIDER);
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
        syncContext, scheduler, xdsClientPoolFactory, mockRandom, registry, rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();

    xdsClient.deliverLdsUpdateWithFilters(
        filterStateTestVhost(), filterStateTestConfigs(STATEFUL_1));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    assertThat(statefulProvider.getAllInstances()).hasSize(1);
    StatefulFilter filter1 = statefulProvider.getInstance(0);
    assertThat(filter1.isShutdown()).isFalse();

    RuntimeException listenerBoom = new RuntimeException("onResult2 boom on cleanup");
    when(mockListener.onResult2(any())).thenThrow(listenerBoom);
    AssertionError err = assertThrows(AssertionError.class,
        () -> xdsClient.deliverError(Status.UNAVAILABLE.withDescription("xds error")));
    assertThat(err.getCause()).isSameInstanceAs(listenerBoom);
    // Filter MUST already be closed by cleanUpRoutesAndCloseFilters(), before resolver.shutdown().
    assertWithMessage("Active filter leaked when cleanUpRoutes listener.onResult2() threw")
        .that(filter1.isShutdown()).isTrue();
  }

  @SuppressWarnings("unchecked")
  @Test
  public void filterState_preCommitOnResult2ThrowsOnClusterSwap_leavesClusterRefsConsistent() {
    StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();
    FilterRegistry registry = FilterRegistry.newRegistry().register(
        statefulProvider, ROUTER_FILTER_PROVIDER);
    resolver = new XdsNameResolver(targetUri, null, AUTHORITY, null, serviceConfigParser,
        syncContext, scheduler, xdsClientPoolFactory, mockRandom, registry, rawBootstrap,
        metricRecorder, nameResolverArgs);
    resolver.start(mockListener);
    FakeXdsClient xdsClient = (FakeXdsClient) resolver.getXdsClient();

    // Update 1: establish live routingConfig on cluster1 with STATEFUL_1.
    xdsClient.deliverLdsUpdateWithFilters(
        filterStateTestVhost(), filterStateTestConfigs(STATEFUL_1));
    createAndDeliverClusterUpdates(xdsClient, cluster1);
    assertThat(xdsClient.cdsWatchers.get(cluster1)).hasSize(1);

    // Update 2: swap cluster1 -> cluster2 while pre-commit listener.onResult2() throws.
    RuntimeException listenerBoom = new RuntimeException("onResult2 boom pre-commit swap");
    when(mockListener.onResult2(any())).thenThrow(listenerBoom);
    Route routeCluster2 = Route.forAction(
        RouteMatch.withPathExactOnly(call1.getFullMethodNameForPath()),
        RouteAction.forCluster(cluster2, NO_HASH_POLICIES, null, null, true),
        NO_FILTER_OVERRIDES);
    VirtualHost vhostCluster2 = VirtualHost.create(
        "vhost-c2",
        ImmutableList.of(expectedLdsResourceName),
        ImmutableList.of(routeCluster2),
        NO_FILTER_OVERRIDES);
    xdsClient.deliverLdsUpdateWithFilters(
        vhostCluster2, filterStateTestConfigs(STATEFUL_1, STATEFUL_2));
    AssertionError err = assertThrows(
        AssertionError.class, () -> createAndDeliverClusterUpdates(xdsClient, cluster2));
    assertThat(err.getCause()).isSameInstanceAs(listenerBoom);

    // Stop throwing, trigger cleanUpRoutes(), then deliver a valid update referencing ONLY
    // cluster2. If updateRoutes() mutated existingClusters/clusterRefs before throwing,
    // cluster1 was never decremented by cleanUpRoutes() and remains leaked in clusterRefs
    // (showing up in the generated service config's childPolicy).
    reset(mockListener);
    when(mockListener.onResult2(any())).thenReturn(Status.OK);
    xdsClient.deliverError(Status.UNAVAILABLE.withDescription("xds error"));
    reset(mockListener);
    when(mockListener.onResult2(any())).thenReturn(Status.OK);
    xdsClient.deliverLdsUpdateWithFilters(
        vhostCluster2, filterStateTestConfigs(STATEFUL_1, STATEFUL_2));
    createAndDeliverClusterUpdates(xdsClient, cluster2);
    verify(mockListener).onResult2(resolutionResultCaptor.capture());
    assertServiceConfigForLoadBalancingConfig(
        Collections.singletonList(cluster2),
        (Map<String, ?>) resolutionResultCaptor.getValue().getServiceConfig().getConfig());
  }
}
