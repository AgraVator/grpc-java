/*
 * Copyright 2021 The gRPC Authors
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
import static io.grpc.xds.CompositeFilterTestHelpers.child;
import static io.grpc.xds.CompositeFilterTestHelpers.compositeAny;
import static io.grpc.xds.CompositeFilterTestHelpers.compositeAnyRunning;
import static io.grpc.xds.CompositeFilterTestHelpers.execute;
import static io.grpc.xds.CompositeFilterTestHelpers.executeChain;
import static io.grpc.xds.CompositeFilterTestHelpers.executeSampled;
import static io.grpc.xds.CompositeFilterTestHelpers.headerMatcher;
import static io.grpc.xds.CompositeFilterTestHelpers.headers;
import static io.grpc.xds.CompositeFilterTestHelpers.matcherList;
import static io.grpc.xds.CompositeFilterTestHelpers.parseComposite;
import static io.grpc.xds.CompositeFilterTestHelpers.parseCompositeOverride;
import static io.grpc.xds.CompositeFilterTestHelpers.perRouteAnyRunning;
import static io.grpc.xds.CompositeFilterTestHelpers.skip;
import static io.grpc.xds.CompositeFilterTestHelpers.statefulChild;
import static io.grpc.xds.CompositeFilterTestHelpers.withSystemProperty;
import static io.grpc.xds.XdsServerWrapper.ATTR_SERVER_ROUTING_CONFIG;
import static io.grpc.xds.XdsServerWrapper.RETRY_DELAY_NANOS;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.net.InetAddresses;
import com.google.common.util.concurrent.SettableFuture;
import com.google.protobuf.Any;
import com.google.protobuf.Message;
import io.envoyproxy.envoy.config.core.v3.SocketAddress.Protocol;
import io.grpc.Attributes;
import io.grpc.ChannelConfigurator;
import io.grpc.InsecureChannelCredentials;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.StatusOr;
import io.grpc.SynchronizationContext;
import io.grpc.internal.FakeClock;
import io.grpc.internal.FixedObjectPool;
import io.grpc.internal.ObjectPool;
import io.grpc.testing.TestMethodDescriptors;
import io.grpc.xds.CompositeFilter.CompositeFilterConfig;
import io.grpc.xds.CompositeFilterTestHelpers.PropertyScope;
import io.grpc.xds.EnvoyServerProtoData.CidrRange;
import io.grpc.xds.EnvoyServerProtoData.FilterChain;
import io.grpc.xds.EnvoyServerProtoData.FilterChainMatch;
import io.grpc.xds.EnvoyServerProtoData.Listener;
import io.grpc.xds.Filter.FilterConfig;
import io.grpc.xds.Filter.FilterConfigParseContext;
import io.grpc.xds.Filter.FilterContext;
import io.grpc.xds.Filter.NamedFilterConfig;
import io.grpc.xds.Filter.ServerBuildContext;
import io.grpc.xds.FilterChainMatchingProtocolNegotiators.FilterChainMatchingHandler.FilterChainSelector;
import io.grpc.xds.StatefulFilter.Config;
import io.grpc.xds.VirtualHost.Route;
import io.grpc.xds.VirtualHost.Route.RouteMatch;
import io.grpc.xds.VirtualHost.Route.RouteMatch.PathMatcher;
import io.grpc.xds.XdsListenerResource.LdsUpdate;
import io.grpc.xds.XdsRouteConfigureResource.RdsUpdate;
import io.grpc.xds.XdsServerBuilder.XdsServingStatusListener;
import io.grpc.xds.XdsServerTestHelper.FakeXdsClient;
import io.grpc.xds.XdsServerTestHelper.FakeXdsClientPoolFactory;
import io.grpc.xds.XdsServerWrapper.ConfigApplyingInterceptor;
import io.grpc.xds.XdsServerWrapper.ServerRoutingConfig;
import io.grpc.xds.client.Bootstrapper;
import io.grpc.xds.client.EnvoyProtoData;
import io.grpc.xds.client.XdsClient;
import io.grpc.xds.client.XdsClient.ResourceWatcher;
import io.grpc.xds.internal.Matchers.HeaderMatcher;
import io.grpc.xds.internal.security.CommonTlsContextTestsUtil;
import io.grpc.xds.internal.security.SslContextProviderSupplier;
import java.io.IOException;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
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
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnit;
import org.mockito.junit.MockitoRule;

@RunWith(JUnit4.class)
public class XdsServerWrapperTest {
  private static final int START_WAIT_AFTER_LISTENER_MILLIS = 100;
  private static final String ROUTER_FILTER_INSTANCE_NAME = "envoy.router";
  private static final RouterFilter.Provider ROUTER_FILTER_PROVIDER = new RouterFilter.Provider();

  // Readability: makes it simpler to distinguish resource parameters.
  private static final ImmutableMap<String, FilterConfig> NO_FILTER_OVERRIDES = ImmutableMap.of();

  private static final String STATEFUL_1 = "stateful_1";
  private static final String STATEFUL_2 = "stateful_2";

  @Rule
  public final MockitoRule mocks = MockitoJUnit.rule();

  @Mock
  private ServerBuilder<?> mockBuilder;
  @Mock
  private Server mockServer;
  @Mock
  private XdsServingStatusListener listener;

  private FilterChainSelectorManager selectorManager = new FilterChainSelectorManager();
  private FakeClock executor = new FakeClock();
  private FakeXdsClient xdsClient = new FakeXdsClient();
  private FilterRegistry filterRegistry = FilterRegistry.getDefaultRegistry();
  private XdsServerWrapper xdsServerWrapper;
  private ServerRoutingConfig noopConfig = ServerRoutingConfig.create(
      ImmutableList.<VirtualHost>of(), ImmutableMap.<Route, ServerInterceptor>of());

  @Before
  public void setup() {
    when(mockBuilder.build()).thenReturn(mockServer);
    xdsServerWrapper = new XdsServerWrapper("0.0.0.0:1", mockBuilder, listener,
            selectorManager, new FakeXdsClientPoolFactory(xdsClient),
            XdsServerTestHelper.RAW_BOOTSTRAP,
            filterRegistry, executor.getScheduledExecutorService());
  }

  @After
  public void tearDown() {
    xdsServerWrapper.shutdownNow();
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testBootstrap() throws Exception {
    Bootstrapper.BootstrapInfo b =
        Bootstrapper.BootstrapInfo.builder()
            .servers(Arrays.asList(
                Bootstrapper.ServerInfo.create("uri", InsecureChannelCredentials.create())))
            .node(EnvoyProtoData.Node.newBuilder().setId("id").build())
            .serverListenerResourceNameTemplate("grpc/server?udpa.resource.listening_address=%s")
            .build();
    XdsClient xdsClient = mock(XdsClient.class);
    XdsListenerResource listenerResource = XdsListenerResource.getInstance();
    when(xdsClient.getBootstrapInfo()).thenReturn(b);
    xdsServerWrapper = new XdsServerWrapper("[::FFFF:129.144.52.38]:80", mockBuilder, listener,
        selectorManager, new FakeXdsClientPoolFactory(xdsClient),
        XdsServerTestHelper.RAW_BOOTSTRAP, filterRegistry, executor.getScheduledExecutorService());
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          xdsServerWrapper.start();
        } catch (IOException ex) {
          // ignore
        }
      }
    });
    verify(xdsClient, timeout(5000)).watchXdsResource(
        eq(listenerResource),
        eq("grpc/server?udpa.resource.listening_address=[::FFFF:129.144.52.38]:80"),
        any(ResourceWatcher.class),
        any(SynchronizationContext.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testBootstrap_ldsResourceNameResolver() throws Exception {
    Bootstrapper.BootstrapInfo b =
        Bootstrapper.BootstrapInfo.builder()
            .servers(
                Arrays.asList(
                    Bootstrapper.ServerInfo.create("uri", InsecureChannelCredentials.create())))
            .node(EnvoyProtoData.Node.newBuilder().setId("id").build())
            .serverListenerResourceNameTemplate("grpc/server?udpa.resource.listening_address=%s")
            .build();
    XdsClient xdsClient = mock(XdsClient.class);
    XdsListenerResource listenerResource = XdsListenerResource.getInstance();
    when(xdsClient.getBootstrapInfo()).thenReturn(b);
    xdsServerWrapper =
        new XdsServerWrapper(
            "[::FFFF:129.144.52.38]:80",
            mockBuilder,
            listener,
            selectorManager,
            new FakeXdsClientPoolFactory(xdsClient),
            XdsServerTestHelper.RAW_BOOTSTRAP,
            addr -> "xdstp://resolved_name/" + addr,
            filterRegistry,
            new FixedObjectPool<>(executor.getScheduledExecutorService()),
            builder -> { });
    Executors.newSingleThreadExecutor()
        .execute(
            new Runnable() {
              @Override
              public void run() {
                try {
                  xdsServerWrapper.start();
                } catch (IOException ex) {
                  // ignore
                }
              }
            });
    verify(xdsClient, timeout(5000))
        .watchXdsResource(
            eq(listenerResource),
            eq("xdstp://resolved_name/[::FFFF:129.144.52.38]:80"),
            any(ResourceWatcher.class),
            any(SynchronizationContext.class));
  }

  @Test
  public void testBootstrap_noTemplate() throws Exception {
    Bootstrapper.BootstrapInfo b =
        Bootstrapper.BootstrapInfo.builder()
            .servers(Arrays.asList(
                Bootstrapper.ServerInfo.create("uri", InsecureChannelCredentials.create())))
            .node(EnvoyProtoData.Node.newBuilder().setId("id").build())
            .build();
    verifyBootstrapFail(b);
  }

  private void verifyBootstrapFail(Bootstrapper.BootstrapInfo b) throws Exception {
    XdsClient xdsClient = mock(XdsClient.class);
    when(xdsClient.getBootstrapInfo()).thenReturn(b);
    xdsServerWrapper = new XdsServerWrapper("0.0.0.0:1", mockBuilder, listener,
            selectorManager, new FakeXdsClientPoolFactory(xdsClient),
            XdsServerTestHelper.RAW_BOOTSTRAP, filterRegistry,
            executor.getScheduledExecutorService());
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    try {
      start.get(5000, TimeUnit.MILLISECONDS);
      fail("Start should throw exception");
    } catch (ExecutionException ex) {
      assertThat(ex.getCause()).isInstanceOf(IOException.class);
      Throwable cause = ex.getCause().getCause();
      assertThat(cause).isInstanceOf(StatusException.class);
      assertThat(((StatusException)cause).getStatus().getCode())
              .isEqualTo(Status.UNAVAILABLE.getCode());
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testBootstrap_templateWithXdstp() throws Exception {
    Bootstrapper.BootstrapInfo b = Bootstrapper.BootstrapInfo.builder()
        .servers(Arrays.asList(
            Bootstrapper.ServerInfo.create(
                "uri", InsecureChannelCredentials.create())))
        .node(EnvoyProtoData.Node.newBuilder().setId("id").build())
        .serverListenerResourceNameTemplate(
            "xdstp://xds.authority.com/envoy.config.listener.v3.Listener/grpc/server/%s")
        .build();
    XdsClient xdsClient = mock(XdsClient.class);
    XdsListenerResource listenerResource = XdsListenerResource.getInstance();
    when(xdsClient.getBootstrapInfo()).thenReturn(b);
    xdsServerWrapper = new XdsServerWrapper("[::FFFF:129.144.52.38]:80", mockBuilder, listener,
        selectorManager, new FakeXdsClientPoolFactory(xdsClient),
        XdsServerTestHelper.RAW_BOOTSTRAP, filterRegistry,
        executor.getScheduledExecutorService());
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          xdsServerWrapper.start();
        } catch (IOException ex) {
          // ignore
        }
      }
    });
    verify(xdsClient, timeout(5000)).watchXdsResource(
        eq(listenerResource),
        eq("xdstp://xds.authority.com/envoy.config.listener.v3.Listener/grpc/server/"
            + "%5B::FFFF:129.144.52.38%5D:80"),
        any(ResourceWatcher.class),
        any(SynchronizationContext.class));
  }

  @Test
  public void shutdown() throws Exception {
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    String ldsWatched = xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    assertThat(ldsWatched).isEqualTo("grpc/server?udpa.resource.listening_address=0.0.0.0:1");
    HttpConnectionManager hcm_virtual = HttpConnectionManager.forVirtualHosts(
            0L, Collections.singletonList(createVirtualHost("virtual-host-0")),
            new ArrayList<NamedFilterConfig>());
    FilterChain f0 = createFilterChain("filter-chain-0", hcm_virtual);
    FilterChain f1 = createFilterChain("filter-chain-1", createRds("rds"));
    xdsClient.deliverLdsUpdate(Collections.singletonList(f0), f1);
    xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);
    xdsClient.deliverRdsUpdate("rds",
            Collections.singletonList(createVirtualHost("virtual-host-1")));
    verify(listener, timeout(5000)).onServing();
    start.get(START_WAIT_AFTER_LISTENER_MILLIS, TimeUnit.MILLISECONDS);
    verify(mockServer).start();
    xdsServerWrapper.shutdown();
    assertThat(xdsServerWrapper.isShutdown()).isTrue();
    assertThat(xdsClient.ldsResource).isNull();
    assertThat(xdsClient.isShutDown()).isTrue();
    verify(mockServer).shutdown();
    assertThat(f0.sslContextProviderSupplier().isShutdown()).isTrue();
    assertThat(f1.sslContextProviderSupplier().isShutdown()).isTrue();
    when(mockServer.isTerminated()).thenReturn(true);
    when(mockServer.awaitTermination(anyLong(), any(TimeUnit.class))).thenReturn(true);
    assertThat(xdsServerWrapper.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    xdsServerWrapper.awaitTermination();
    assertThat(xdsServerWrapper.isTerminated()).isTrue();
    assertThat(start.get()).isSameInstanceAs(xdsServerWrapper);
  }

  @Test
  public void shutdown_inflight() throws Exception {
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    String ldsWatched = xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    assertThat(ldsWatched).isEqualTo("grpc/server?udpa.resource.listening_address=0.0.0.0:1");
    HttpConnectionManager hcmVirtual = HttpConnectionManager.forVirtualHosts(
            0L, Collections.singletonList(createVirtualHost("virtual-host-0")),
            new ArrayList<NamedFilterConfig>());
    FilterChain f0 = createFilterChain("filter-chain-0", createRds("rds"));
    FilterChain f1 = createFilterChain("filter-chain-1", hcmVirtual);
    xdsClient.deliverLdsUpdate(Collections.singletonList(f0), f1);
    xdsServerWrapper.shutdown();
    when(mockServer.isTerminated()).thenReturn(true);
    when(mockServer.awaitTermination(anyLong(), any(TimeUnit.class))).thenReturn(true);
    assertThat(xdsServerWrapper.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
    xdsServerWrapper.awaitTermination();
    assertThat(xdsServerWrapper.isTerminated()).isTrue();
    verify(mockServer, never()).start();
    assertThat(xdsServerWrapper.isShutdown()).isTrue();
    assertThat(xdsClient.ldsResource).isNull();
    assertThat(xdsClient.isShutDown()).isTrue();
    verify(mockServer).shutdown();
    assertThat(f0.sslContextProviderSupplier().isShutdown()).isTrue();
    assertThat(f1.sslContextProviderSupplier().isShutdown()).isTrue();
    assertThat(start.isDone()).isFalse(); //shall we set initialStatus when shutdown?
  }

  @Test
  public void shutdown_afterResourceNotExist() throws Exception {
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    String ldsResource = xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    Status notFoundStatus = Status.NOT_FOUND.withDescription("Resource not found: " + ldsResource);
    xdsClient.ldsWatcher.onResourceChanged(StatusOr.fromStatus(notFoundStatus));
    verify(listener, timeout(5000)).onNotServing(any());
    try {
      start.get(START_WAIT_AFTER_LISTENER_MILLIS, TimeUnit.MILLISECONDS);
      fail("server should not start() successfully.");
    } catch (TimeoutException ex) {
      // expect to block here.
      assertThat(start.isDone()).isFalse();
    }
    verify(mockBuilder, times(1)).build();
    verify(mockServer, never()).start();
    verify(mockServer).shutdown();
    when(mockServer.isShutdown()).thenReturn(true);
    when(mockServer.isTerminated()).thenReturn(true);
    verify(listener, times(1)).onNotServing(any(Throwable.class));
    xdsServerWrapper.shutdown();
    assertThat(xdsServerWrapper.isShutdown()).isTrue();
    assertThat(xdsClient.ldsResource).isNull();
    assertThat(xdsClient.isShutDown()).isTrue();
    verify(mockBuilder, times(1)).build();
    verify(mockServer, times(1)).shutdown();
    xdsServerWrapper.awaitTermination(1, TimeUnit.SECONDS);
    assertThat(xdsServerWrapper.isTerminated()).isTrue();
  }

  @Test
  public void shutdown_pendingRetry() throws Exception {
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    when(mockServer.start()).thenThrow(new IOException("error!"));
    FilterChain filterChain = createFilterChain("filter-chain-1", createRds("rds"));
    SslContextProviderSupplier sslSupplier = filterChain.sslContextProviderSupplier();
    xdsClient.deliverLdsUpdate(Collections.singletonList(filterChain), null);
    xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);
    xdsClient.deliverRdsUpdate("rds",
            Collections.singletonList(createVirtualHost("virtual-host-1")));
    try {
      start.get(5000, TimeUnit.MILLISECONDS);
      fail("Start should throw exception");
    } catch (ExecutionException ex) {
      assertThat(ex.getCause()).isInstanceOf(IOException.class);
    }
    assertThat(executor.getPendingTasks().size()).isEqualTo(1);
    verify(mockServer).start();
    verify(mockServer, never()).shutdown();
    xdsServerWrapper.shutdown();
    verify(mockServer).shutdown();
    when(mockServer.isTerminated()).thenReturn(true);
    assertThat(sslSupplier.isShutdown()).isTrue();
    assertThat(executor.getPendingTasks().size()).isEqualTo(0);
    verify(listener, never()).onNotServing(any(Throwable.class));
    verify(listener, never()).onServing();
    xdsServerWrapper.awaitTermination();
    assertThat(xdsServerWrapper.isTerminated()).isTrue();
  }

  @Test
  public void shutdownNow_startThreadShouldNotLeak() throws Exception {
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor()
        .execute(
            new Runnable() {
              @Override
              public void run() {
                try {
                  start.set(xdsServerWrapper.start());
                } catch (Exception ex) {
                  start.setException(ex);
                }
              }
            });
    assertThat(xdsClient.ldsResource.get(5, TimeUnit.SECONDS))
        .isEqualTo("grpc/server?udpa.resource.listening_address=0.0.0.0:1");
    xdsServerWrapper.shutdownNow();
    try {
      start.get(5, TimeUnit.SECONDS);
      fail("should have thrown but not");
    } catch (ExecutionException ex) {
      assertThat(ex).hasCauseThat().isInstanceOf(IOException.class);
      assertThat(ex).hasCauseThat().hasMessageThat().isEqualTo("server is forcefully shut down");
    }
  }

  @Test
  public void shutdownNow_afterShutdown_stillUnblocksStartThread() throws Exception {
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor()
        .execute(
            new Runnable() {
              @Override
              public void run() {
                try {
                  start.set(xdsServerWrapper.start());
                } catch (Exception ex) {
                  start.setException(ex);
                }
              }
            });
    assertThat(xdsClient.ldsResource.get(5, TimeUnit.SECONDS))
        .isEqualTo("grpc/server?udpa.resource.listening_address=0.0.0.0:1");
    xdsServerWrapper.shutdown();
    xdsServerWrapper.shutdownNow();
    try {
      start.get(5, TimeUnit.SECONDS);
      fail("should have thrown but not");
    } catch (ExecutionException ex) {
      assertThat(ex).hasCauseThat().isInstanceOf(IOException.class);
      assertThat(ex).hasCauseThat().hasMessageThat().isEqualTo("server is forcefully shut down");
    }
  }

  @Test
  public void shutdownNow_calledTwice_forcefullyShutsDownDelegateOnce() throws Exception {
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor()
        .execute(
            new Runnable() {
              @Override
              public void run() {
                try {
                  start.set(xdsServerWrapper.start());
                } catch (Exception ex) {
                  start.setException(ex);
                }
              }
            });
    assertThat(xdsClient.ldsResource.get(5, TimeUnit.SECONDS))
        .isEqualTo("grpc/server?udpa.resource.listening_address=0.0.0.0:1");
    xdsServerWrapper.shutdownNow();
    xdsServerWrapper.shutdownNow();
    try {
      start.get(5, TimeUnit.SECONDS);
      fail("should have thrown but not");
    } catch (ExecutionException ex) {
      assertThat(ex).hasCauseThat().isInstanceOf(IOException.class);
    }
    verify(mockServer, times(1)).shutdownNow();
  }

  @Test
  public void initialStartIoException() throws Exception {
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    when(mockServer.start()).thenThrow(new IOException("error!"));
    xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    FilterChain filterChain = createFilterChain("filter-chain-1", createRds("rds"));
    xdsClient.deliverLdsUpdate(Collections.singletonList(filterChain), null);
    xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);
    xdsClient.deliverRdsUpdate("rds",
            Collections.singletonList(createVirtualHost("virtual-host-1")));
    try {
      start.get(5000, TimeUnit.MILLISECONDS);
      fail("Start should throw exception");
    } catch (ExecutionException ex) {
      assertThat(ex.getCause()).isInstanceOf(IOException.class);
      assertThat(ex.getCause().getMessage()).isEqualTo("error!");
    }
  }

  @Test
  public void discoverState_virtualhost() throws Exception {
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    String ldsWatched = xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    assertThat(ldsWatched).isEqualTo("grpc/server?udpa.resource.listening_address=0.0.0.0:1");
    VirtualHost virtualHost =
            VirtualHost.create(
                    "virtual-host", Collections.singletonList("auth"), new ArrayList<Route>(),
                    ImmutableMap.<String, FilterConfig>of());
    HttpConnectionManager httpConnectionManager = HttpConnectionManager.forVirtualHosts(
            0L, Collections.singletonList(virtualHost), new ArrayList<NamedFilterConfig>());
    EnvoyServerProtoData.FilterChain filterChain = EnvoyServerProtoData.FilterChain.create(
            "filter-chain-foo", createMatch(), httpConnectionManager, createTls(),
            mock(TlsContextManager.class));
    xdsClient.deliverLdsUpdate(Collections.singletonList(filterChain), null);
    start.get(5000, TimeUnit.MILLISECONDS);
    assertThat(ldsWatched).isEqualTo("grpc/server?udpa.resource.listening_address=0.0.0.0:1");
    assertThat(selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().size())
        .isEqualTo(1);
    ServerRoutingConfig realConfig =
        selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().get(filterChain).get();
    assertThat(realConfig.virtualHosts()).isEqualTo(httpConnectionManager.virtualHosts());
    assertThat(realConfig.interceptors()).isEqualTo(ImmutableMap.of());
    verify(listener).onServing();
    verify(mockServer).start();
  }

  @Test
  public void discoverState_restart_afterResourceNotExist() throws Exception {
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    String ldsResource = xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    assertThat(ldsResource).isEqualTo("grpc/server?udpa.resource.listening_address=0.0.0.0:1");
    VirtualHost virtualHost =
            VirtualHost.create(
                    "virtual-host", Collections.singletonList("auth"), new ArrayList<Route>(),
                    ImmutableMap.<String, FilterConfig>of());
    HttpConnectionManager httpConnectionManager = HttpConnectionManager.forVirtualHosts(
            0L, Collections.singletonList(virtualHost), new ArrayList<NamedFilterConfig>());
    EnvoyServerProtoData.FilterChain filterChain = EnvoyServerProtoData.FilterChain.create(
            "filter-chain-foo", createMatch(), httpConnectionManager, createTls(),
            mock(TlsContextManager.class));
    xdsClient.deliverLdsUpdate(Collections.singletonList(filterChain), null);
    start.get(5000, TimeUnit.MILLISECONDS);
    verify(listener).onServing();
    verify(mockServer).start();

    // server shutdown after resourceDoesNotExist
    Status notFoundStatus = Status.NOT_FOUND.withDescription("Resource not found: " + ldsResource);
    xdsClient.ldsWatcher.onResourceChanged(StatusOr.fromStatus(notFoundStatus));
    verify(mockServer).shutdown();

    // re-deliver lds resource
    reset(mockServer);
    reset(listener);
    xdsClient.deliverLdsUpdate(Collections.singletonList(filterChain), null);
    verify(listener).onServing();
    verify(mockServer).start();
  }

  @Test
  public void onChanged_listenerIsNull()
      throws ExecutionException, InterruptedException, TimeoutException {
    xdsServerWrapper = new XdsServerWrapper("10.1.2.3:1", mockBuilder, listener,
        selectorManager, new FakeXdsClientPoolFactory(xdsClient),
        XdsServerTestHelper.RAW_BOOTSTRAP,
        filterRegistry, executor.getScheduledExecutorService());
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    String ldsResource = xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    assertThat(ldsResource).isEqualTo("grpc/server?udpa.resource.listening_address=10.1.2.3:1");
    VirtualHost virtualHost =
        VirtualHost.create(
            "virtual-host", Collections.singletonList("auth"), new ArrayList<Route>(),
            ImmutableMap.<String, FilterConfig>of());

    xdsClient.deliverLdsUpdateWithApiListener(0L, Arrays.asList(virtualHost));

    verify(listener, timeout(10000)).onNotServing(any());
  }

  @Test
  public void onChanged_listenerAddressMissingPort()
      throws ExecutionException, InterruptedException, TimeoutException {
    xdsServerWrapper = new XdsServerWrapper("10.1.2.3:1", mockBuilder, listener,
        selectorManager, new FakeXdsClientPoolFactory(xdsClient),
        XdsServerTestHelper.RAW_BOOTSTRAP,
        filterRegistry, executor.getScheduledExecutorService());
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    String ldsResource = xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    assertThat(ldsResource).isEqualTo("grpc/server?udpa.resource.listening_address=10.1.2.3:1");
    VirtualHost virtualHost =
        VirtualHost.create(
            "virtual-host", Collections.singletonList("auth"), new ArrayList<Route>(),
            ImmutableMap.<String, FilterConfig>of());
    HttpConnectionManager httpConnectionManager = HttpConnectionManager.forVirtualHosts(
        0L, Collections.singletonList(virtualHost), new ArrayList<NamedFilterConfig>());
    EnvoyServerProtoData.FilterChain filterChain = EnvoyServerProtoData.FilterChain.create(
        "filter-chain-foo", createMatch(), httpConnectionManager, createTls(),
        mock(TlsContextManager.class));
    LdsUpdate listenerUpdate = LdsUpdate.forTcpListener(
        Listener.create("listener", "20.3.4.5:",
            ImmutableList.copyOf(Collections.singletonList(filterChain)), null, Protocol.TCP));

    xdsClient.deliverLdsUpdate(listenerUpdate);

    verify(listener, timeout(10000)).onNotServing(any());
  }

  @Test
  public void onChanged_listenerAddressMismatch()
      throws ExecutionException, InterruptedException, TimeoutException {
    xdsServerWrapper = new XdsServerWrapper("10.1.2.3:1", mockBuilder, listener,
        selectorManager, new FakeXdsClientPoolFactory(xdsClient),
        XdsServerTestHelper.RAW_BOOTSTRAP,
        filterRegistry, executor.getScheduledExecutorService());
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    String ldsResource = xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    assertThat(ldsResource).isEqualTo("grpc/server?udpa.resource.listening_address=10.1.2.3:1");
    VirtualHost virtualHost =
        VirtualHost.create(
            "virtual-host", Collections.singletonList("auth"), new ArrayList<Route>(),
            ImmutableMap.<String, FilterConfig>of());
    HttpConnectionManager httpConnectionManager = HttpConnectionManager.forVirtualHosts(
        0L, Collections.singletonList(virtualHost), new ArrayList<NamedFilterConfig>());
    EnvoyServerProtoData.FilterChain filterChain = EnvoyServerProtoData.FilterChain.create(
        "filter-chain-foo", createMatch(), httpConnectionManager, createTls(),
        mock(TlsContextManager.class));
    // A wildcard port must not make a mismatched listener address valid.
    LdsUpdate listenerUpdate = LdsUpdate.forTcpListener(
        Listener.create("listener", "20.3.4.5:0",
            ImmutableList.copyOf(Collections.singletonList(filterChain)), null, Protocol.TCP));

    xdsClient.deliverLdsUpdate(listenerUpdate);

    verify(listener, timeout(10000)).onNotServing(any());
  }

  @Test
  public void onChanged_listenerAddressPortMismatch()
      throws ExecutionException, InterruptedException, TimeoutException {
    xdsServerWrapper = new XdsServerWrapper("10.1.2.3:1", mockBuilder, listener,
        selectorManager, new FakeXdsClientPoolFactory(xdsClient),
        XdsServerTestHelper.RAW_BOOTSTRAP,
        filterRegistry, executor.getScheduledExecutorService());
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    String ldsResource = xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    assertThat(ldsResource).isEqualTo("grpc/server?udpa.resource.listening_address=10.1.2.3:1");
    VirtualHost virtualHost =
        VirtualHost.create(
            "virtual-host", Collections.singletonList("auth"), new ArrayList<Route>(),
            ImmutableMap.<String, FilterConfig>of());
    HttpConnectionManager httpConnectionManager = HttpConnectionManager.forVirtualHosts(
        0L, Collections.singletonList(virtualHost), new ArrayList<NamedFilterConfig>());
    EnvoyServerProtoData.FilterChain filterChain = EnvoyServerProtoData.FilterChain.create(
        "filter-chain-foo", createMatch(), httpConnectionManager, createTls(),
        mock(TlsContextManager.class));
    LdsUpdate listenerUpdate = LdsUpdate.forTcpListener(
        Listener.create("listener", "10.1.2.3:2",
            ImmutableList.copyOf(Collections.singletonList(filterChain)), null, Protocol.TCP));

    xdsClient.deliverLdsUpdate(listenerUpdate);

    verify(listener, timeout(10000)).onNotServing(any());
  }

  @Test
  public void onChanged_listenerAddressWildcardPort()
      throws ExecutionException, InterruptedException, TimeoutException {
    xdsServerWrapper = new XdsServerWrapper("10.1.2.3:1", mockBuilder, listener,
        selectorManager, new FakeXdsClientPoolFactory(xdsClient),
        XdsServerTestHelper.RAW_BOOTSTRAP,
        filterRegistry, executor.getScheduledExecutorService());
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    String ldsResource = xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    assertThat(ldsResource).isEqualTo("grpc/server?udpa.resource.listening_address=10.1.2.3:1");
    VirtualHost virtualHost =
        VirtualHost.create(
            "virtual-host", Collections.singletonList("auth"), new ArrayList<Route>(),
            ImmutableMap.<String, FilterConfig>of());
    HttpConnectionManager httpConnectionManager = HttpConnectionManager.forVirtualHosts(
        0L, Collections.singletonList(virtualHost), new ArrayList<NamedFilterConfig>());
    EnvoyServerProtoData.FilterChain filterChain = EnvoyServerProtoData.FilterChain.create(
        "filter-chain-foo", createMatch(), httpConnectionManager, createTls(),
        mock(TlsContextManager.class));
    LdsUpdate listenerUpdate = LdsUpdate.forTcpListener(
        Listener.create("listener", "10.1.2.3:0",
            ImmutableList.copyOf(Collections.singletonList(filterChain)), null, Protocol.TCP));

    xdsClient.deliverLdsUpdate(listenerUpdate);

    verify(listener, timeout(10000)).onServing();
  }

  @Test
  public void discoverState_rds() throws Exception {
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    String ldsWatched = xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    assertThat(ldsWatched).isEqualTo("grpc/server?udpa.resource.listening_address=0.0.0.0:1");
    VirtualHost virtualHost = createVirtualHost("virtual-host-0");
    HttpConnectionManager hcmVirtual = HttpConnectionManager.forVirtualHosts(
            0L, Collections.singletonList(virtualHost), new ArrayList<NamedFilterConfig>());
    EnvoyServerProtoData.FilterChain f0 = createFilterChain("filter-chain-0", hcmVirtual);
    EnvoyServerProtoData.FilterChain f1 = createFilterChain("filter-chain-1", createRds("r0"));
    xdsClient.setExpectedRdsCount(3);
    xdsClient.deliverLdsUpdate(Arrays.asList(f0, f1), null);
    assertThat(start.isDone()).isFalse();
    assertThat(selectorManager.getSelectorToUpdateSelector()).isNull();
    verify(mockServer, never()).start();
    verify(listener, never()).onServing();

    EnvoyServerProtoData.FilterChain f2 = createFilterChain("filter-chain-2", createRds("r1"));
    EnvoyServerProtoData.FilterChain f3 = createFilterChain("filter-chain-3", createRds("r2"));
    xdsClient.deliverLdsUpdate(Arrays.asList(f0, f2), f3);
    verify(mockServer, never()).start();
    verify(listener, never()).onServing();
    xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);

    xdsClient.deliverRdsUpdate("r1",
            Collections.singletonList(createVirtualHost("virtual-host-1")));
    verify(mockServer, never()).start();
    xdsClient.deliverRdsUpdate("r2",
            Collections.singletonList(createVirtualHost("virtual-host-2")));
    start.get(5000, TimeUnit.MILLISECONDS);
    verify(mockServer).start();
    ServerRoutingConfig realConfig =
        selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().get(f0).get();
    assertThat(realConfig.virtualHosts()).isEqualTo(
        Collections.singletonList(createVirtualHost("virtual-host-0")));
    assertThat(realConfig.interceptors()).isEqualTo(ImmutableMap.of());
    assertThat(selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().size())
        .isEqualTo(2);
    realConfig = selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().get(f2).get();
    assertThat(realConfig.virtualHosts()).isEqualTo(
        Collections.singletonList(createVirtualHost("virtual-host-1")));
    assertThat(realConfig.interceptors()).isEqualTo(ImmutableMap.of());
    realConfig = selectorManager.getSelectorToUpdateSelector().getDefaultRoutingConfig().get();
    assertThat(realConfig.virtualHosts()).isEqualTo(
        Collections.singletonList(createVirtualHost("virtual-host-2")));
    assertThat(selectorManager.getSelectorToUpdateSelector().getDefaultSslContextProviderSupplier())
        .isEqualTo(f3.sslContextProviderSupplier());
  }

  @Test
  public void discoverState_oneRdsToMultipleFilterChain() throws Exception {
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    String ldsWatched = xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    assertThat(ldsWatched).isEqualTo("grpc/server?udpa.resource.listening_address=0.0.0.0:1");
    EnvoyServerProtoData.FilterChain f0 = createFilterChain("filter-chain-0", createRds("r0"));
    EnvoyServerProtoData.FilterChain f1 = createFilterChain("filter-chain-1", createRds("r0"));
    EnvoyServerProtoData.FilterChain f2 = createFilterChain("filter-chain-2", createRds("r0"));

    xdsClient.deliverLdsUpdate(Arrays.asList(f0, f1), f2);
    assertThat(start.isDone()).isFalse();
    assertThat(selectorManager.getSelectorToUpdateSelector()).isNull();

    xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);
    xdsClient.deliverRdsUpdate("r0",
            Collections.singletonList(createVirtualHost("virtual-host-0")));
    start.get(5000, TimeUnit.MILLISECONDS);
    verify(mockServer, times(1)).start();
    ServerRoutingConfig realConfig =
        selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().get(f0).get();
    assertThat(realConfig.virtualHosts()).isEqualTo(
        Collections.singletonList(createVirtualHost("virtual-host-0")));
    assertThat(realConfig.interceptors()).isEqualTo(ImmutableMap.of());

    realConfig = selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().get(f1).get();
    assertThat(realConfig.virtualHosts()).isEqualTo(
        Collections.singletonList(createVirtualHost("virtual-host-0")));
    assertThat(realConfig.interceptors()).isEqualTo(ImmutableMap.of());

    realConfig = selectorManager.getSelectorToUpdateSelector().getDefaultRoutingConfig().get();
    assertThat(realConfig.virtualHosts()).isEqualTo(
        Collections.singletonList(createVirtualHost("virtual-host-0")));
    assertThat(realConfig.interceptors()).isEqualTo(ImmutableMap.of());
    assertThat(selectorManager.getSelectorToUpdateSelector().getDefaultSslContextProviderSupplier())
        .isSameInstanceAs(f2.sslContextProviderSupplier());

    EnvoyServerProtoData.FilterChain f3 = createFilterChain("filter-chain-3", createRds("r0"));
    EnvoyServerProtoData.FilterChain f4 = createFilterChain("filter-chain-4", createRds("r1"));
    EnvoyServerProtoData.FilterChain f5 = createFilterChain("filter-chain-4", createRds("r1"));
    xdsClient.setExpectedRdsCount(1);
    xdsClient.deliverLdsUpdate(Arrays.asList(f5, f3), f4);
    xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);
    xdsClient.deliverRdsUpdate("r1",
            Collections.singletonList(createVirtualHost("virtual-host-1")));
    xdsClient.deliverRdsUpdate("r0",
            Collections.singletonList(createVirtualHost("virtual-host-0")));

    assertThat(selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().size())
        .isEqualTo(2);
    realConfig = selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().get(f5).get();
    assertThat(realConfig.virtualHosts()).isEqualTo(
        Collections.singletonList(createVirtualHost("virtual-host-1")));
    assertThat(realConfig.interceptors()).isEqualTo(ImmutableMap.of());
    realConfig = selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().get(f3).get();
    assertThat(realConfig.virtualHosts()).isEqualTo(
        Collections.singletonList(createVirtualHost("virtual-host-0")));
    assertThat(realConfig.interceptors()).isEqualTo(ImmutableMap.of());

    realConfig = selectorManager.getSelectorToUpdateSelector().getDefaultRoutingConfig().get();
    assertThat(realConfig.virtualHosts()).isEqualTo(
        Collections.singletonList(createVirtualHost("virtual-host-1")));
    assertThat(realConfig.interceptors()).isEqualTo(ImmutableMap.of());

    assertThat(selectorManager.getSelectorToUpdateSelector().getDefaultSslContextProviderSupplier())
        .isSameInstanceAs(f4.sslContextProviderSupplier());
    verify(mockServer, times(1)).start();
    xdsServerWrapper.shutdown();
    verify(mockServer, times(1)).shutdown();
    when(mockServer.isTerminated()).thenReturn(true);
    xdsServerWrapper.awaitTermination();
    assertThat(xdsServerWrapper.isTerminated()).isTrue();
  }

  @Test
  public void discoverState_rds_onError_and_resourceNotExist() throws Exception {
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    String ldsWatched = xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    assertThat(ldsWatched).isEqualTo("grpc/server?udpa.resource.listening_address=0.0.0.0:1");
    VirtualHost virtualHost = createVirtualHost("virtual-host-0");
    HttpConnectionManager hcmVirtual = HttpConnectionManager.forVirtualHosts(
            0L, Collections.singletonList(virtualHost), new ArrayList<NamedFilterConfig>());
    EnvoyServerProtoData.FilterChain f0 = createFilterChain("filter-chain-0", hcmVirtual);
    EnvoyServerProtoData.FilterChain f1 = createFilterChain("filter-chain-1", createRds("r0"));
    xdsClient.deliverLdsUpdate(Arrays.asList(f0, f1), null);
    xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);
    xdsClient.rdsWatchers.get("r0").onResourceChanged(StatusOr.fromStatus(Status.CANCELLED));
    start.get(5000, TimeUnit.MILLISECONDS);
    assertThat(selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().size())
        .isEqualTo(2);
    ServerRoutingConfig realConfig =
        selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().get(f1).get();
    assertThat(realConfig.virtualHosts()).isEmpty();
    assertThat(realConfig.interceptors()).isEmpty();

    realConfig = selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().get(f0).get();
    assertThat(realConfig.virtualHosts()).isEqualTo(hcmVirtual.virtualHosts());
    assertThat(realConfig.interceptors()).isEqualTo(ImmutableMap.of());

    xdsClient.deliverRdsUpdate("r0",
            Collections.singletonList(createVirtualHost("virtual-host-1")));
    realConfig = selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().get(f1).get();
    assertThat(realConfig.virtualHosts()).isEqualTo(
        Collections.singletonList(createVirtualHost("virtual-host-1")));
    assertThat(realConfig.interceptors()).isEqualTo(ImmutableMap.of());

    xdsClient.rdsWatchers.get("r0").onAmbientError(Status.CANCELLED);
    realConfig = selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().get(f1).get();
    assertThat(realConfig.virtualHosts()).isEqualTo(
        Collections.singletonList(createVirtualHost("virtual-host-1")));
    assertThat(realConfig.interceptors()).isEqualTo(ImmutableMap.of());

    Status notFoundStatus = Status.NOT_FOUND.withDescription("Resource r0 does not exist");
    xdsClient.rdsWatchers.get("r0").onResourceChanged(StatusOr.fromStatus(notFoundStatus));
    realConfig = selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().get(f1).get();
    assertThat(realConfig.virtualHosts()).isEmpty();
    assertThat(realConfig.interceptors()).isEmpty();
  }

  @Test
  public void error() throws Exception {
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    String ldsResource = xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    Status notFoundStatus = Status.NOT_FOUND.withDescription(
        "FakeXdsClient: Resource not found: " + ldsResource);
    xdsClient.ldsWatcher.onResourceChanged(StatusOr.fromStatus(notFoundStatus));
    verify(listener, timeout(5000)).onNotServing(any());
    try {
      start.get(START_WAIT_AFTER_LISTENER_MILLIS, TimeUnit.MILLISECONDS);
      fail("server should not start()");
    } catch (TimeoutException ex) {
      // expect to block here.
      assertThat(start.isDone()).isFalse();
    }
    verify(listener, times(1)).onNotServing(any(StatusException.class));
    verify(mockBuilder, times(1)).build();
    FilterChain filterChain0 = createFilterChain("filter-chain-0", createRds("rds"));
    SslContextProviderSupplier sslSupplier0 = filterChain0.sslContextProviderSupplier();
    xdsClient.deliverLdsUpdate(Collections.singletonList(filterChain0), null);
    ResourceWatcher<RdsUpdate> saveRdsWatcher = xdsClient.rdsWatchers.get("rds");
    xdsClient.ldsWatcher.onResourceChanged(StatusOr.fromStatus(Status.INTERNAL));
    assertThat(selectorManager.getSelectorToUpdateSelector())
        .isSameInstanceAs(FilterChainSelector.NO_FILTER_CHAIN);
    verify(mockBuilder, times(1)).build();
    verify(listener, times(2)).onNotServing(any(StatusException.class));
    assertThat(sslSupplier0.isShutdown()).isFalse();

    when(mockServer.start()).thenThrow(new IOException("error!"))
            .thenReturn(mockServer);
    FilterChain filterChain1 = createFilterChain("filter-chain-1", createRds("rds"));
    SslContextProviderSupplier sslSupplier1 = filterChain1.sslContextProviderSupplier();
    xdsClient.deliverLdsUpdate(Collections.singletonList(filterChain1), null);
    assertThat(sslSupplier0.isShutdown()).isTrue();
    xdsClient.deliverRdsUpdate("rds",
            Collections.singletonList(createVirtualHost("virtual-host-1")));
    try {
      start.get(5000, TimeUnit.MILLISECONDS);
      fail("Start should throw exception");
    } catch (ExecutionException ex) {
      assertThat(ex.getCause()).isInstanceOf(IOException.class);
      assertThat(ex.getCause().getMessage()).isEqualTo("error!");
    }
    assertThat(executor.forwardNanos(RETRY_DELAY_NANOS)).isEqualTo(1);
    verify(mockBuilder, times(1)).build();
    verify(mockServer, times(2)).start();
    verify(listener, times(1)).onServing();
    assertThat(selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().size())
        .isEqualTo(1);
    ServerRoutingConfig realConfig =
        selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().get(filterChain1).get();
    assertThat(realConfig.virtualHosts()).isEqualTo(
        Collections.singletonList(createVirtualHost("virtual-host-1")));
    assertThat(realConfig.interceptors()).isEqualTo(ImmutableMap.of());

    // xds update after start
    xdsClient.deliverRdsUpdate("rds",
            Collections.singletonList(createVirtualHost("virtual-host-2")));
    assertThat(sslSupplier1.isShutdown()).isFalse();
    xdsClient.ldsWatcher.onAmbientError(Status.DEADLINE_EXCEEDED);
    verify(mockBuilder, times(1)).build();
    verify(mockServer, times(2)).start();
    verify(listener, times(2)).onNotServing(any(StatusException.class));
    assertThat(selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().size())
        .isEqualTo(1);
    realConfig = selectorManager.getSelectorToUpdateSelector().getRoutingConfigs()
        .get(filterChain1).get();
    assertThat(realConfig.virtualHosts()).isEqualTo(
        Collections.singletonList(createVirtualHost("virtual-host-2")));
    assertThat(realConfig.interceptors()).isEqualTo(ImmutableMap.of());

    assertThat(sslSupplier1.isShutdown()).isFalse();

    // not serving after serving
    xdsClient.ldsWatcher.onResourceChanged(StatusOr.fromStatus(notFoundStatus));
    assertThat(xdsClient.rdsWatchers).isEmpty();
    verify(mockServer, times(3)).shutdown(); // This is the 3rd shutdown in the test.
    when(mockServer.isShutdown()).thenReturn(true);
    assertThat(selectorManager.getSelectorToUpdateSelector())
        .isSameInstanceAs(FilterChainSelector.NO_FILTER_CHAIN);
    verify(listener, times(3)).onNotServing(any(StatusException.class));
    assertThat(sslSupplier1.isShutdown()).isTrue();
    assertThat(xdsClient.rdsWatchers.get("rds")).isNull();
    // no op
    saveRdsWatcher.onResourceChanged(StatusOr.fromValue(
        new RdsUpdate(Collections.singletonList(createVirtualHost("virtual-host-1")))));
    verify(mockBuilder, times(1)).build();
    verify(mockServer, times(2)).start();
    verify(listener, times(1)).onServing();

    // cancel retry
    when(mockServer.start()).thenThrow(new IOException("error1!"))
            .thenThrow(new IOException("error2!"))
            .thenReturn(mockServer);
    FilterChain filterChain2 = createFilterChain("filter-chain-2", createRds("rds"));
    SslContextProviderSupplier sslSupplier2 = filterChain2.sslContextProviderSupplier();
    xdsClient.deliverLdsUpdate(Collections.singletonList(filterChain2), null);
    xdsClient.deliverRdsUpdate("rds",
            Collections.singletonList(createVirtualHost("virtual-host-1")));
    assertThat(sslSupplier1.isShutdown()).isTrue();
    verify(mockBuilder, times(2)).build();
    when(mockServer.isShutdown()).thenReturn(false);
    verify(mockServer, times(3)).start();
    verify(listener, times(1)).onServing();
    verify(listener, times(3)).onNotServing(any(StatusException.class));
    assertThat(selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().size())
        .isEqualTo(1);
    realConfig = selectorManager.getSelectorToUpdateSelector().getRoutingConfigs()
        .get(filterChain2).get();
    assertThat(realConfig.virtualHosts()).isEqualTo(
        Collections.singletonList(createVirtualHost("virtual-host-1")));
    assertThat(realConfig.interceptors()).isEqualTo(ImmutableMap.of());

    assertThat(executor.numPendingTasks()).isEqualTo(1);
    xdsClient.ldsWatcher.onResourceChanged(StatusOr.fromStatus(notFoundStatus));
    verify(mockServer, times(4)).shutdown();
    verify(listener, times(4)).onNotServing(any(StatusException.class));
    verify(listener, times(1)).onNotServing(any(IOException.class));
    when(mockServer.isShutdown()).thenReturn(true);
    assertThat(executor.numPendingTasks()).isEqualTo(0);
    assertThat(sslSupplier2.isShutdown()).isTrue();

    // serving after not serving
    FilterChain filterChain3 = createFilterChain("filter-chain-2", createRds("rds"));
    SslContextProviderSupplier sslSupplier3 = filterChain3.sslContextProviderSupplier();
    xdsClient.deliverLdsUpdate(Collections.singletonList(filterChain3), null);
    xdsClient.deliverRdsUpdate("rds",
            Collections.singletonList(createVirtualHost("virtual-host-1")));
    verify(mockBuilder, times(3)).build();
    verify(mockServer, times(4)).start();
    verify(listener, times(1)).onServing();
    when(mockServer.isShutdown()).thenReturn(false);
    verify(listener, times(4)).onNotServing(any(StatusException.class));

    assertThat(selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().size())
        .isEqualTo(1);
    realConfig = selectorManager.getSelectorToUpdateSelector().getRoutingConfigs()
        .get(filterChain3).get();
    assertThat(realConfig.virtualHosts()).isEqualTo(
        Collections.singletonList(createVirtualHost("virtual-host-1")));
    assertThat(realConfig.interceptors()).isEqualTo(ImmutableMap.of());

    xdsServerWrapper.shutdown();
    verify(mockServer, times(5)).shutdown();
    assertThat(sslSupplier3.isShutdown()).isTrue();
    when(mockServer.awaitTermination(anyLong(), any(TimeUnit.class))).thenReturn(true);
    assertThat(xdsServerWrapper.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  @SuppressWarnings("unchecked")
  public void interceptor_success() throws Exception {
    ArgumentCaptor<ConfigApplyingInterceptor> interceptorCaptor =
        ArgumentCaptor.forClass(ConfigApplyingInterceptor.class);
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    verify(mockBuilder).intercept(interceptorCaptor.capture());
    ConfigApplyingInterceptor interceptor = interceptorCaptor.getValue();
    RouteMatch routeMatch =
        RouteMatch.create(
            PathMatcher.fromPath("/FooService/barMethod", true),
            Collections.<HeaderMatcher>emptyList(), null);
    Route route = Route.forAction(routeMatch, null,
        ImmutableMap.<String, FilterConfig>of());
    VirtualHost virtualHost  = VirtualHost.create(
        "v1", Collections.singletonList("foo.google.com"), Arrays.asList(route),
        ImmutableMap.<String, FilterConfig>of());
    final List<Integer> interceptorTrace = new ArrayList<>();
    ServerInterceptor interceptor0 = new ServerInterceptor() {
      @Override
      public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(ServerCall<ReqT, RespT> call,
          Metadata headers, ServerCallHandler<ReqT, RespT> next) {
        interceptorTrace.add(0);
        return next.startCall(call, headers);
      }
    };
    ServerRoutingConfig realConfig = ServerRoutingConfig.create(
        ImmutableList.of(virtualHost), ImmutableMap.of(route, interceptor0));
    ServerCall<Void, Void> serverCall = mock(ServerCall.class);
    when(serverCall.getMethodDescriptor()).thenReturn(createMethod("FooService/barMethod"));
    when(serverCall.getAttributes()).thenReturn(
        Attributes.newBuilder().set(ATTR_SERVER_ROUTING_CONFIG,
            new AtomicReference<>(realConfig)).build());
    when(serverCall.getAuthority()).thenReturn("foo.google.com");
    ServerCallHandler<Void, Void> next = mock(ServerCallHandler.class);
    interceptor.interceptCall(serverCall, new Metadata(), next);
    verify(next).startCall(eq(serverCall), any(Metadata.class));
    assertThat(interceptorTrace).isEqualTo(Arrays.asList(0));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void interceptor_virtualHostNotMatch() throws Exception {
    ArgumentCaptor<ConfigApplyingInterceptor> interceptorCaptor =
            ArgumentCaptor.forClass(ConfigApplyingInterceptor.class);
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    verify(mockBuilder).intercept(interceptorCaptor.capture());
    ConfigApplyingInterceptor interceptor = interceptorCaptor.getValue();
    ServerRoutingConfig routingConfig =
        createRoutingConfig("/FooService/barMethod", "foo.google.com");
    ServerCall<Void, Void> serverCall = mock(ServerCall.class);
    when(serverCall.getAttributes()).thenReturn(
        Attributes.newBuilder().set(ATTR_SERVER_ROUTING_CONFIG,
            new AtomicReference<>(routingConfig)).build());
    when(serverCall.getAuthority()).thenReturn("not-match.google.com");

    Filter.Provider filterProvider = mock(Filter.Provider.class);
    when(filterProvider.typeUrls()).thenReturn(new String[]{"filter-type-url"});
    when(filterProvider.isServerFilter()).thenReturn(true);
    filterRegistry.register(filterProvider);

    ServerCallHandler<Void, Void> next = mock(ServerCallHandler.class);
    interceptor.interceptCall(serverCall, new Metadata(), next);
    verify(next, never()).startCall(any(ServerCall.class), any(Metadata.class));
    ArgumentCaptor<Status> statusCaptor = ArgumentCaptor.forClass(Status.class);
    verify(serverCall).close(statusCaptor.capture(), any(Metadata.class));
    Status status = statusCaptor.getValue();
    assertThat(status.getCode()).isEqualTo(Status.UNAVAILABLE.getCode());
    assertThat(status.getDescription()).isEqualTo("Could not find xDS virtual host matching RPC");
  }

  @Test
  @SuppressWarnings("unchecked")
  public void interceptor_routeNotMatch() throws Exception {
    ArgumentCaptor<ConfigApplyingInterceptor> interceptorCaptor =
            ArgumentCaptor.forClass(ConfigApplyingInterceptor.class);
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    verify(mockBuilder).intercept(interceptorCaptor.capture());
    ConfigApplyingInterceptor interceptor = interceptorCaptor.getValue();
    ServerRoutingConfig routingConfig =
        createRoutingConfig("/FooService/barMethod", "foo.google.com");
    ServerCall<Void, Void> serverCall = mock(ServerCall.class);
    when(serverCall.getAttributes()).thenReturn(
            Attributes.newBuilder()
                .set(ATTR_SERVER_ROUTING_CONFIG, new AtomicReference<>(routingConfig)).build());
    when(serverCall.getMethodDescriptor()).thenReturn(createMethod("NotMatchMethod"));
    when(serverCall.getAuthority()).thenReturn("foo.google.com");

    Filter.Provider filterProvider = mock(Filter.Provider.class);
    when(filterProvider.typeUrls()).thenReturn(new String[]{"filter-type-url"});
    when(filterProvider.isServerFilter()).thenReturn(true);
    filterRegistry.register(filterProvider);

    ServerCallHandler<Void, Void> next = mock(ServerCallHandler.class);
    interceptor.interceptCall(serverCall, new Metadata(), next);
    verify(next, never()).startCall(any(ServerCall.class), any(Metadata.class));
    ArgumentCaptor<Status> statusCaptor = ArgumentCaptor.forClass(Status.class);
    verify(serverCall).close(statusCaptor.capture(), any(Metadata.class));
    Status status = statusCaptor.getValue();
    assertThat(status.getCode()).isEqualTo(Status.UNAVAILABLE.getCode());
    assertThat(status.getDescription()).isEqualTo("Could not find xDS route matching RPC");
  }

  @Test
  @SuppressWarnings("unchecked")
  public void interceptor_invalidRouteAction() throws Exception {
    ArgumentCaptor<ConfigApplyingInterceptor> interceptorCaptor =
        ArgumentCaptor.forClass(ConfigApplyingInterceptor.class);
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    verify(mockBuilder).intercept(interceptorCaptor.capture());
    ConfigApplyingInterceptor interceptor = interceptorCaptor.getValue();
    ServerRoutingConfig routingConfig =
        createRoutingConfig(
            "/FooService/barMethod",
            "foo.google.com",
            Route.RouteAction.forCluster(
                "cluster", Collections.<Route.RouteAction.HashPolicy>emptyList(), null, null,
                false));
    ServerCall<Void, Void> serverCall = mock(ServerCall.class);
    when(serverCall.getAttributes()).thenReturn(
        Attributes.newBuilder()
            .set(ATTR_SERVER_ROUTING_CONFIG, new AtomicReference<>(routingConfig)).build());
    when(serverCall.getMethodDescriptor()).thenReturn(createMethod("FooService/barMethod"));
    when(serverCall.getAuthority()).thenReturn("foo.google.com");

    Filter.Provider filterProvider = mock(Filter.Provider.class);
    when(filterProvider.typeUrls()).thenReturn(new String[]{"filter-type-url"});
    when(filterProvider.isServerFilter()).thenReturn(true);
    filterRegistry.register(filterProvider);

    ServerCallHandler<Void, Void> next = mock(ServerCallHandler.class);
    interceptor.interceptCall(serverCall, new Metadata(), next);
    verify(next, never()).startCall(any(ServerCall.class), any(Metadata.class));
    ArgumentCaptor<Status> statusCaptor = ArgumentCaptor.forClass(Status.class);
    verify(serverCall).close(statusCaptor.capture(), any(Metadata.class));
    Status status = statusCaptor.getValue();
    assertThat(status.getCode()).isEqualTo(Status.UNAVAILABLE.getCode());
    assertThat(status.getDescription()).isEqualTo("Invalid xDS route action for matching "
        + "route: only Route.non_forwarding_action should be allowed.");
  }

  @Test
  @SuppressWarnings("unchecked")
  public void interceptor_failingRouterConfig() throws Exception {
    ArgumentCaptor<ConfigApplyingInterceptor> interceptorCaptor =
            ArgumentCaptor.forClass(ConfigApplyingInterceptor.class);
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    verify(mockBuilder).intercept(interceptorCaptor.capture());
    ConfigApplyingInterceptor interceptor = interceptorCaptor.getValue();
    ServerCall<Void, Void> serverCall = mock(ServerCall.class);

    when(serverCall.getAttributes()).thenReturn(
        Attributes.newBuilder().set(ATTR_SERVER_ROUTING_CONFIG,
            new AtomicReference<>(ServerRoutingConfig.FAILING_ROUTING_CONFIG)).build());

    ServerCallHandler<Void, Void> next = mock(ServerCallHandler.class);
    interceptor.interceptCall(serverCall, new Metadata(), next);
    verify(next, never()).startCall(any(ServerCall.class), any(Metadata.class));
    ArgumentCaptor<Status> statusCaptor = ArgumentCaptor.forClass(Status.class);
    verify(serverCall).close(statusCaptor.capture(), any(Metadata.class));
    Status status = statusCaptor.getValue();
    assertThat(status.getCode()).isEqualTo(Status.UNAVAILABLE.getCode());
    assertThat(status.getDescription()).isEqualTo(
        "Missing or broken xDS routing config: RDS config unavailable.");
  }

  @Test
  @SuppressWarnings("unchecked")
  public void buildInterceptor_inline() throws Exception {
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    xdsClient.ldsResource.get(5, TimeUnit.SECONDS);
    RouteMatch routeMatch =
        RouteMatch.create(
            PathMatcher.fromPath("/FooService/barMethod", true),
            Collections.<HeaderMatcher>emptyList(), null);

    Filter filter = mock(Filter.class);
    Filter.Provider filterProvider = mock(Filter.Provider.class);
    when(filterProvider.typeUrls()).thenReturn(new String[]{"filter-type-url"});
    when(filterProvider.isServerFilter()).thenReturn(true);
    when(filterProvider.newInstance(any(FilterContext.class))).thenReturn(filter);
    filterRegistry.register(filterProvider);

    FilterConfig f0 = mock(FilterConfig.class);
    FilterConfig f0Override = mock(FilterConfig.class);
    when(f0.typeUrl()).thenReturn("filter-type-url");
    when(f0Override.typeUrl()).thenReturn("filter-type-url");
    final List<Integer> interceptorTrace = new ArrayList<>();
    ServerInterceptor interceptor0 = new ServerInterceptor() {
      @Override
      public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(ServerCall<ReqT, RespT> call,
          Metadata headers, ServerCallHandler<ReqT, RespT> next) {
        interceptorTrace.add(0);
        return next.startCall(call, headers);
      }
    };
    ServerInterceptor interceptor1 = new ServerInterceptor() {
      @Override
      public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(ServerCall<ReqT, RespT> call,
          Metadata headers, ServerCallHandler<ReqT, RespT> next) {
        interceptorTrace.add(1);
        return next.startCall(call, headers);
      }
    };
    when(filter.buildServerInterceptor(eq(f0), isNull(), any(ServerBuildContext.class)))
        .thenReturn(interceptor0);
    when(filter.buildServerInterceptor(eq(f0), eq(f0Override), any(ServerBuildContext.class)))
        .thenReturn(interceptor1);
    Route route = Route.forAction(routeMatch, null,
        ImmutableMap.<String, FilterConfig>of());
    VirtualHost virtualHost  = VirtualHost.create(
        "v1", Collections.singletonList("foo.google.com"), Arrays.asList(route),
        ImmutableMap.of("filter-config-name-0", f0Override));
    HttpConnectionManager hcmVirtual = HttpConnectionManager.forVirtualHosts(
        0L, Collections.singletonList(virtualHost),
        Arrays.asList(new NamedFilterConfig("filter-config-name-0", f0),
            new NamedFilterConfig("filter-config-name-1", f0)));
    EnvoyServerProtoData.FilterChain filterChain = createFilterChain("filter-chain-0", hcmVirtual);
    xdsClient.deliverLdsUpdate(Collections.singletonList(filterChain), null);
    start.get(5000, TimeUnit.MILLISECONDS);
    verify(mockServer).start();
    assertThat(selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().size())
        .isEqualTo(1);
    ServerInterceptor realInterceptor = selectorManager.getSelectorToUpdateSelector()
        .getRoutingConfigs().get(filterChain).get().interceptors().get(route);
    assertThat(realInterceptor).isNotNull();

    ServerCall<Void, Void> serverCall = mock(ServerCall.class);
    ServerCallHandler<Void, Void> mockNext = mock(ServerCallHandler.class);
    final ServerCall.Listener<Void> listener = new ServerCall.Listener<Void>() {};
    when(mockNext.startCall(any(ServerCall.class), any(Metadata.class))).thenReturn(listener);
    realInterceptor.interceptCall(serverCall, new Metadata(), mockNext);
    assertThat(interceptorTrace).isEqualTo(Arrays.asList(1, 0));
    verify(mockNext).startCall(eq(serverCall), any(Metadata.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void buildInterceptor_rds() throws Exception {
    final SettableFuture<Server> start = SettableFuture.create();
    Executors.newSingleThreadExecutor().execute(new Runnable() {
      @Override
      public void run() {
        try {
          start.set(xdsServerWrapper.start());
        } catch (Exception ex) {
          start.setException(ex);
        }
      }
    });
    xdsClient.ldsResource.get(5, TimeUnit.SECONDS);

    Filter filter = mock(Filter.class);
    Filter.Provider filterProvider = mock(Filter.Provider.class);
    when(filterProvider.typeUrls()).thenReturn(new String[]{"filter-type-url"});
    when(filterProvider.isServerFilter()).thenReturn(true);
    when(filterProvider.newInstance(any(FilterContext.class))).thenReturn(filter);
    filterRegistry.register(filterProvider);

    FilterConfig f0 = mock(FilterConfig.class);
    FilterConfig f0Override = mock(FilterConfig.class);
    when(f0.typeUrl()).thenReturn("filter-type-url");
    when(f0Override.typeUrl()).thenReturn("filter-type-url");
    final List<Integer> interceptorTrace = new ArrayList<>();
    ServerInterceptor interceptor0 = new ServerInterceptor() {
      @Override
      public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(ServerCall<ReqT, RespT> call,
          Metadata headers, ServerCallHandler<ReqT, RespT> next) {
        interceptorTrace.add(0);
        return next.startCall(call, headers);
      }
    };
    ServerInterceptor interceptor1 = new ServerInterceptor() {
      @Override
      public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(ServerCall<ReqT, RespT> call,
          Metadata headers, ServerCallHandler<ReqT, RespT> next) {
        interceptorTrace.add(1);
        return next.startCall(call, headers);
      }
    };
    when(filter.buildServerInterceptor(eq(f0), isNull(), any(ServerBuildContext.class)))
        .thenReturn(interceptor0);
    when(filter.buildServerInterceptor(eq(f0), eq(f0Override), any(ServerBuildContext.class)))
        .thenReturn(interceptor1);
    RouteMatch routeMatch =
        RouteMatch.create(
            PathMatcher.fromPath("/FooService/barMethod", true),
            Collections.<HeaderMatcher>emptyList(), null);

    HttpConnectionManager rdsHcm = HttpConnectionManager.forRdsName(0L, "r0",
        Arrays.asList(new NamedFilterConfig("filter-config-name-0", f0),
            new NamedFilterConfig("filter-config-name-1", f0)));
    EnvoyServerProtoData.FilterChain filterChain = createFilterChain("filter-chain-0", rdsHcm);
    xdsClient.deliverLdsUpdate(Collections.singletonList(filterChain), null);
    Route route = Route.forAction(routeMatch, null,
        ImmutableMap.<String, FilterConfig>of());
    VirtualHost virtualHost  = VirtualHost.create(
        "v1", Collections.singletonList("foo.google.com"), Arrays.asList(route),
        ImmutableMap.of("filter-config-name-0", f0Override));
    xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);
    xdsClient.deliverRdsUpdate("r0", Collections.singletonList(virtualHost));
    start.get(5000, TimeUnit.MILLISECONDS);
    verify(mockServer).start();
    assertThat(selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().size())
        .isEqualTo(1);
    ServerInterceptor realInterceptor = selectorManager.getSelectorToUpdateSelector()
        .getRoutingConfigs().get(filterChain).get().interceptors().get(route);
    assertThat(realInterceptor).isNotNull();

    ServerCall<Void, Void> serverCall = mock(ServerCall.class);
    ServerCallHandler<Void, Void> mockNext = mock(ServerCallHandler.class);
    final ServerCall.Listener<Void> listener = new ServerCall.Listener<Void>() {};
    when(mockNext.startCall(any(ServerCall.class), any(Metadata.class))).thenReturn(listener);
    realInterceptor.interceptCall(serverCall, new Metadata(), mockNext);
    assertThat(interceptorTrace).isEqualTo(Arrays.asList(1, 0));
    verify(mockNext).startCall(eq(serverCall), any(Metadata.class));

    virtualHost  = VirtualHost.create(
        "v1", Collections.singletonList("foo.google.com"), Arrays.asList(route),
         ImmutableMap.<String, FilterConfig>of());
    xdsClient.deliverRdsUpdate("r0", Collections.singletonList(virtualHost));
    realInterceptor = selectorManager.getSelectorToUpdateSelector().getRoutingConfigs()
        .get(filterChain).get().interceptors().get(route);
    assertThat(realInterceptor).isNotNull();
    interceptorTrace.clear();
    realInterceptor.interceptCall(serverCall, new Metadata(), mockNext);
    assertThat(interceptorTrace).isEqualTo(Arrays.asList(0, 0));
    verify(mockNext, times(2)).startCall(eq(serverCall), any(Metadata.class));

    Status notFoundStatus = Status.NOT_FOUND.withDescription("Resource r0 does not exist");
    xdsClient.rdsWatchers.get("r0").onResourceChanged(StatusOr.fromStatus(notFoundStatus));
    assertThat(selectorManager.getSelectorToUpdateSelector().getRoutingConfigs()
        .get(filterChain).get()).isEqualTo(noopConfig);
  }

  // Begin filter state tests.

  @Test
  public void filterState_survivesLds() {
    StatefulFilter.Provider statefulFilterProvider = new StatefulFilter.Provider();
    FilterRegistry filterRegistry = filterStateTestFilterRegistry(statefulFilterProvider);
    SettableFuture<Server> serverStart = filterStateTestStartServer(filterRegistry);

    VirtualHost vhost = filterStateTestVhost();

    // LDS 1.
    FilterChain lds1FilterChain = createFilterChain("chain_0",
        createHcm(vhost, filterStateTestConfigs(STATEFUL_1, STATEFUL_2)));
    xdsClient.deliverLdsUpdate(lds1FilterChain, null);
    verifyServerStarted(serverStart);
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
    FilterChain lds2FilterChain = createFilterChain("chain_0",
        createHcm(vhost, filterStateTestConfigs(STATEFUL_1, STATEFUL_2)));
    xdsClient.deliverLdsUpdate(lds2FilterChain, null);
    ImmutableList<StatefulFilter> lds2Snapshot = statefulFilterProvider.getAllInstances();
    // Filter names hasn't changed, so expecting no new StatefulFilter instances.
    assertWithMessage("LDS 2: Expected Filter instances to be reused across LDS updates")
        .that(lds2Snapshot).isEqualTo(lds1Snapshot);

    // LDS 3: Filter "STATEFUL_2" removed.
    FilterChain lds3FilterChain = createFilterChain("chain_0",
        createHcm(vhost, filterStateTestConfigs(STATEFUL_1)));
    xdsClient.deliverLdsUpdate(lds3FilterChain, null);
    ImmutableList<StatefulFilter> lds3Snapshot = statefulFilterProvider.getAllInstances();
    // Again, no new StatefulFilter instances should be created.
    assertWithMessage("LDS 3: Expected Filter instances to be reused across LDS updates")
        .that(lds3Snapshot).isEqualTo(lds1Snapshot);
    // Verify the shutdown state.
    assertThat(lds1Filter1.isShutdown()).isFalse();
    assertWithMessage("LDS 3: Expected %s to be shut down", lds1Filter2)
        .that(lds1Filter2.isShutdown()).isTrue();

    // LDS 4: Filter "STATEFUL_2" added back.
    FilterChain lds4FilterChain = createFilterChain("chain_0",
        createHcm(vhost, filterStateTestConfigs(STATEFUL_1, STATEFUL_2)));
    xdsClient.deliverLdsUpdate(lds4FilterChain, null);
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

  @Test
  public void filterState_survivesRds() throws Exception {
    StatefulFilter.Provider statefulFilterProvider = new StatefulFilter.Provider();
    FilterRegistry filterRegistry = filterStateTestFilterRegistry(statefulFilterProvider);
    SettableFuture<Server> serverStart = filterStateTestStartServer(filterRegistry);

    String rdsName = "rds.example.com";

    // LDS 1.
    FilterChain fc1 = createFilterChain("fc1",
        createHcmForRds(rdsName, filterStateTestConfigs(STATEFUL_1, STATEFUL_2)));
    xdsClient.deliverLdsUpdate(fc1, null);
    xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);
    verify(listener, never()).onServing();
    // Filters are staged and created when the selector is published after RDS arrives.
    assertWithMessage("LDS 1: expected no filter instances before RDS resolves")
        .that(statefulFilterProvider.getAllInstances()).isEmpty();

    // RDS 1.
    VirtualHost vhost1 = filterStateTestVhost();
    xdsClient.deliverRdsUpdate(rdsName, vhost1);
    verifyServerStarted(serverStart);
    assertThat(getSelectorRoutingConfigs()).hasSize(1);
    assertThat(getSelectorVhosts(fc1)).containsExactly(vhost1);
    ImmutableList<StatefulFilter> rds1Snapshot = statefulFilterProvider.getAllInstances();
    assertWithMessage("RDS 1: expected to create filter instances").that(rds1Snapshot).hasSize(2);
    // Naming: rds<RDS#>Filter<name#>
    StatefulFilter rds1Filter1 = rds1Snapshot.get(0);
    StatefulFilter rds1Filter2 = rds1Snapshot.get(1);
    assertThat(rds1Filter1).isNotSameInstanceAs(rds1Filter2);

    // RDS 2: exactly the same as RDS 1.
    xdsClient.deliverRdsUpdate(rdsName, vhost1);
    assertThat(getSelectorRoutingConfigs()).hasSize(1);
    assertThat(getSelectorVhosts(fc1)).containsExactly(vhost1);
    ImmutableList<StatefulFilter> rds2Snapshot = statefulFilterProvider.getAllInstances();
    // Neither should any subsequent RDS updates.
    assertWithMessage("RDS 2: Expected Filter instances to be reused across RDS route updates")
        .that(rds2Snapshot).isEqualTo(rds1Snapshot);

    // RDS 3: Contains a per-route override for STATEFUL_1.
    VirtualHost vhost3 = filterStateTestVhost(vhost1.name(), ImmutableMap.of(
        STATEFUL_1, new Config("RDS3")
    ));
    xdsClient.deliverRdsUpdate(rdsName, vhost3);
    assertThat(getSelectorRoutingConfigs()).hasSize(1);
    assertThat(getSelectorVhosts(fc1)).containsExactly(vhost3);
    ImmutableList<StatefulFilter> rds3Snapshot = statefulFilterProvider.getAllInstances();
    // As with any other Route update, typed_per_filter_config overrides should not result in
    // creating new filter instances.
    assertWithMessage("RDS 3: Expected Filter instances to be reused on per-route filter overrides")
        .that(rds3Snapshot).isEqualTo(rds1Snapshot);
  }

  @Test
  public void filterState_uniquePerFilterChain() {
    StatefulFilter.Provider statefulFilterProvider = new StatefulFilter.Provider();
    FilterRegistry filterRegistry = filterStateTestFilterRegistry(statefulFilterProvider);
    SettableFuture<Server> serverStart = filterStateTestStartServer(filterRegistry);

    // Prepare multiple filter chains matchers for testing.
    FilterChainMatch matcherA = createMatchSrcIp("3fff:a::/32");
    FilterChainMatch matcherB = createMatchSrcIp("3fff:b::/32");

    // Vhosts won't change too.
    VirtualHost vhostA = filterStateTestVhost("stateful_vhost_a");
    VirtualHost vhostB = filterStateTestVhost("stateful_vhost_b");

    // LDS 1.
    FilterChain lds1ChainA = createFilterChain("chain_a",
        createHcm(vhostA, filterStateTestConfigs(STATEFUL_1, STATEFUL_2)),
        matcherA);
    FilterChain lds1ChainB = createFilterChain("chain_b",
        createHcm(vhostB, filterStateTestConfigs(STATEFUL_2)),
        matcherB);

    xdsClient.deliverLdsUpdate(ImmutableList.of(lds1ChainA, lds1ChainB), null);
    verifyServerStarted(serverStart);
    ImmutableList<StatefulFilter> lds1Snapshot = statefulFilterProvider.getAllInstances();
    // Verify that filter with name STATEFUL_2 produced separate instances unique per filter chain.
    assertWithMessage("LDS 1: expected to create filter instances").that(lds1Snapshot).hasSize(3);
    // Naming: lds<LDS#>Chain<name>Filter<name#>
    StatefulFilter lds1ChainAFilter1 = lds1Snapshot.get(0);
    StatefulFilter lds1ChainAFilter2 = lds1Snapshot.get(1);
    StatefulFilter lds1ChainBFilter2 = lds1Snapshot.get(2);
    assertThat(lds1ChainAFilter2).isNotSameInstanceAs(lds1ChainBFilter2);

    // LDS 2: In chain B filter with name STATEFUL_1 is replaced STATEFUL_2.
    FilterChain lds2ChainA = createFilterChain("chain_a",
        createHcm(vhostA, filterStateTestConfigs(STATEFUL_1, STATEFUL_2)),
        matcherA);
    FilterChain lds2ChainB = createFilterChain("chain_b",
        createHcm(vhostB, filterStateTestConfigs(STATEFUL_1)),
        matcherB);

    xdsClient.deliverLdsUpdate(ImmutableList.of(lds2ChainA, lds2ChainB), null);
    ImmutableList<StatefulFilter> lds2Snapshot = statefulFilterProvider.getAllInstances();
    assertWithMessage("LDS 2: expected a distinct instance of filter %s for Chain B", STATEFUL_1)
        .that(lds2Snapshot).hasSize(4);
    StatefulFilter lds2ChainBFilter1 = lds2Snapshot.get(3);
    assertThat(lds2ChainBFilter1).isNotSameInstanceAs(lds1ChainAFilter1);
    // Confirm correct STATEFUL_2 has been shut down.
    assertThat(lds1ChainBFilter2.isShutdown()).isTrue();
    assertThat(lds1ChainAFilter2.isShutdown()).isFalse();

    // LDS 3: Add default chain
    // Default filter chain is an exception from the uniqueness rule, and we need to make sure
    // that this is accounted for when we're tracking active filters per unique FilterChain.
    FilterChain lds3ChainDefault = createFilterChain("chain_default",
        createHcm(vhostA, filterStateTestConfigs(STATEFUL_1, STATEFUL_2)),
        matcherA);
    xdsClient.deliverLdsUpdate(ImmutableList.of(lds2ChainA, lds2ChainB), lds3ChainDefault);
    ImmutableList<StatefulFilter> lds3Snapshot = statefulFilterProvider.getAllInstances();
    assertWithMessage("LDS 3: Expected two new distinct filter instances for default chain")
        .that(lds3Snapshot).hasSize(6);
    StatefulFilter lds3ChainDefaultFilter1 = lds3Snapshot.get(4);
    StatefulFilter lds3ChainDefaultFilter2 = lds3Snapshot.get(5);
    // STATEFUL_1 in default chain not the same STATEFUL_1 in chain A or B
    assertThat(lds3ChainDefaultFilter1).isNotSameInstanceAs(lds1ChainAFilter1);
    assertThat(lds3ChainDefaultFilter1).isNotSameInstanceAs(lds2ChainBFilter1);
    // STATEFUL_2 in default chain not the same STATEFUL_1 in chain A
    assertThat(lds3ChainDefaultFilter2).isNotSameInstanceAs(lds1ChainAFilter2);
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
    // Setup the server with filter containing StatefulFilter.Provider for two distict type URLs.
    StatefulFilter.Provider statefulFilterProvider = new StatefulFilter.Provider();
    String altTypeUrl = "type.googleapis.com/grpc.test.AltStatefulFilter";
    StatefulFilter.Provider altStatefulFilterProvider = new StatefulFilter.Provider(altTypeUrl);
    FilterRegistry filterRegistry = FilterRegistry.newRegistry()
        .register(statefulFilterProvider, altStatefulFilterProvider, ROUTER_FILTER_PROVIDER);
    SettableFuture<Server> serverStart = filterStateTestStartServer(filterRegistry);

    // Test a normal chain and the default chain, as it's handled separately.
    VirtualHost vhost = filterStateTestVhost();

    // LDS 1.
    ImmutableList<NamedFilterConfig> lds1Confgs = filterStateTestConfigs(STATEFUL_1, STATEFUL_2);
    FilterChain lds1ChainA = createFilterChain("chain_a", createHcm(vhost, lds1Confgs));
    FilterChain lds1ChainDefault = createFilterChain("chain_default", createHcm(vhost, lds1Confgs));
    xdsClient.deliverLdsUpdate(lds1ChainA, lds1ChainDefault);
    verifyServerStarted(serverStart);
    ImmutableList<StatefulFilter> lds1Snapshot = statefulFilterProvider.getAllInstances();
    assertWithMessage("LDS 1: expected to create filter instances").that(lds1Snapshot).hasSize(4);
    // Naming: lds<LDS#>Chain<name>Filter<name#>
    StatefulFilter lds1ChainAFilter1 = lds1Snapshot.get(0);
    StatefulFilter lds1ChainAFilter2 = lds1Snapshot.get(1);
    StatefulFilter lds1ChainDefaultFilter1 = lds1Snapshot.get(2);
    StatefulFilter lds1ChainDefaultFilter2 = lds1Snapshot.get(3);

    // LDS 2: Filter STATEFUL_2 present, but with a different typeUrl: altTypeUrl.
    ImmutableList<NamedFilterConfig> lds2Confgs = ImmutableList.of(
        new NamedFilterConfig(STATEFUL_1, new StatefulFilter.Config(STATEFUL_1)),
        new NamedFilterConfig(STATEFUL_2, new StatefulFilter.Config(STATEFUL_2, altTypeUrl)),
        new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG)
    );
    FilterChain lds2ChainA = createFilterChain("chain_a", createHcm(vhost, lds2Confgs));
    FilterChain lds2ChainDefault = createFilterChain("chain_default", createHcm(vhost, lds2Confgs));
    xdsClient.deliverLdsUpdate(lds2ChainA, lds2ChainDefault);
    ImmutableList<StatefulFilter> lds2Snapshot = statefulFilterProvider.getAllInstances();
    ImmutableList<StatefulFilter> lds2SnapshotAlt = altStatefulFilterProvider.getAllInstances();
    // Filter "STATEFUL_2" has different typeUrl, and should be treated as a new filter.
    // No changes in the snapshot of normal stateful filters.
    assertThat(lds2Snapshot).isEqualTo(lds1Snapshot);
    // Two new filter instances is created by altStatefulFilterProvider for chainA and chainDefault.
    assertWithMessage("LDS 2: expected new filter instances for type %s", altTypeUrl)
        .that(lds2SnapshotAlt).hasSize(2);
    StatefulFilter lds2ChainAFilter2Alt = lds2SnapshotAlt.get(0);
    StatefulFilter lds2ChainADefault2Alt = lds2SnapshotAlt.get(1);
    // Confirm two new distict instances of STATEFUL_2 were created.
    assertThat(lds2ChainAFilter2Alt).isNotSameInstanceAs(lds1ChainAFilter2);
    assertThat(lds2ChainADefault2Alt).isNotSameInstanceAs(lds1ChainDefaultFilter2);
    assertThat(lds2ChainAFilter2Alt).isNotSameInstanceAs(lds2ChainADefault2Alt);
    // Verify the instance of STATEFUL_2 of the old type are shutdown.
    assertThat(lds1ChainAFilter2.isShutdown()).isTrue();
    assertThat(lds1ChainDefaultFilter2.isShutdown()).isTrue();
    // Verify the new instances of STATEFUL_2 and the old instances of STATEFUL_1 are running.
    assertThat(lds2ChainAFilter2Alt.isShutdown()).isFalse();
    assertThat(lds2ChainADefault2Alt.isShutdown()).isFalse();
    assertThat(lds1ChainAFilter1.isShutdown()).isFalse();
    assertThat(lds1ChainDefaultFilter1.isShutdown()).isFalse();
  }

  /**
   * Verifies that all filter instances are shutdown (closed) on LDS resource not found.
   */
  @Test
  public void filterState_shutdown_onLdsNotFound() {
    StatefulFilter.Provider statefulFilterProvider = new StatefulFilter.Provider();
    FilterRegistry filterRegistry = filterStateTestFilterRegistry(statefulFilterProvider);
    SettableFuture<Server> serverStart = filterStateTestStartServer(filterRegistry);

    // Test a normal chain and the default chain, as it's handled separately.
    VirtualHost vhost = filterStateTestVhost();
    FilterChain chainA = createFilterChain("chain_a",
        createHcm(vhost, filterStateTestConfigs(STATEFUL_1)));
    FilterChain chainDefault = createFilterChain("chain_default",
        createHcm(vhost, filterStateTestConfigs(STATEFUL_2)));

    // LDS 1.
    xdsClient.deliverLdsUpdate(chainA, chainDefault);
    verifyServerStarted(serverStart);
    ImmutableList<StatefulFilter> lds1Snapshot = statefulFilterProvider.getAllInstances();
    assertWithMessage("LDS 1: expected to create filter instances").that(lds1Snapshot).hasSize(2);
    // Naming: lds<LDS#>Chain<name>Filter<name#>
    StatefulFilter lds1ChainAFilter1 = lds1Snapshot.get(0);
    StatefulFilter lds1ChainDefaultFilter2 = lds1Snapshot.get(1);

    // LDS 2: resource not found.
    xdsClient.deliverLdsResourceNotFound();
    // Verify shutdown.
    assertThat(lds1ChainAFilter1.isShutdown()).isTrue();
    assertThat(lds1ChainDefaultFilter2.isShutdown()).isTrue();
  }

  /**
   * Verifies that all filter instances of a filter chain are shutdown when said chain is removed.
   */
  @Test
  public void filterState_shutdown_onChainRemoved() {
    StatefulFilter.Provider statefulFilterProvider = new StatefulFilter.Provider();
    FilterRegistry filterRegistry = filterStateTestFilterRegistry(statefulFilterProvider);
    SettableFuture<Server> serverStart = filterStateTestStartServer(filterRegistry);

    ImmutableList<NamedFilterConfig> configs = filterStateTestConfigs(STATEFUL_1, STATEFUL_2);
    FilterChain chainA = createFilterChain("chain_a",
        createHcm(filterStateTestVhost("stateful_vhost_a"), configs),
        createMatchSrcIp("3fff:a::/32"));
    FilterChain chainB = createFilterChain("chain_b",
        createHcm(filterStateTestVhost("stateful_vhost_b"), configs),
        createMatchSrcIp("3fff:b::/32"));
    FilterChain chainDefault = createFilterChain("chain_default",
        createHcm(filterStateTestVhost("stateful_vhost_default"), configs),
        createMatchSrcIp("3fff:defa::/32"));

    // LDS 1.
    xdsClient.deliverLdsUpdate(ImmutableList.of(chainA, chainB), chainDefault);
    verifyServerStarted(serverStart);
    ImmutableList<StatefulFilter> lds1Snapshot = statefulFilterProvider.getAllInstances();
    assertWithMessage("LDS 1: expected to create filter instances").that(lds1Snapshot).hasSize(6);
    StatefulFilter chainAFilter1 = lds1Snapshot.get(0);
    StatefulFilter chainAFilter2 = lds1Snapshot.get(1);
    StatefulFilter chainBFilter1 = lds1Snapshot.get(2);
    StatefulFilter chainBFilter2 = lds1Snapshot.get(3);
    StatefulFilter chainDefaultFilter1 = lds1Snapshot.get(4);
    StatefulFilter chainDefaultFilter2 = lds1Snapshot.get(5);

    // LDS 2: ChainB and ChainDefault are gone.
    xdsClient.deliverLdsUpdate(chainA, null);
    assertThat(statefulFilterProvider.getAllInstances()).isEqualTo(lds1Snapshot);
    // ChainA filters not shutdown (just in case).
    assertThat(chainAFilter1.isShutdown()).isFalse();
    assertThat(chainAFilter2.isShutdown()).isFalse();
    // ChainB and ChainDefault filters shutdown.
    assertWithMessage("chainBFilter1").that(chainBFilter1.isShutdown()).isTrue();
    assertWithMessage("chainBFilter2").that(chainBFilter2.isShutdown()).isTrue();
    assertWithMessage("chainDefaultFilter1").that(chainDefaultFilter1.isShutdown()).isTrue();
    assertWithMessage("chainDefaultFilter2").that(chainDefaultFilter2.isShutdown()).isTrue();
  }

  /**
   * Verifies that all filter instances are shutdown (closed) on LDS ResourceWatcher shutdown.
   */
  @Test
  public void filterState_shutdown_onServerShutdown() {
    StatefulFilter.Provider statefulFilterProvider = new StatefulFilter.Provider();
    FilterRegistry filterRegistry = filterStateTestFilterRegistry(statefulFilterProvider);
    SettableFuture<Server> serverStart = filterStateTestStartServer(filterRegistry);

    // Test a normal chain and the default chain, as it's handled separately.
    VirtualHost vhost = filterStateTestVhost();
    FilterChain chainA = createFilterChain("chain_a",
        createHcm(vhost, filterStateTestConfigs(STATEFUL_1)));
    FilterChain chainDefault = createFilterChain("chain_default",
        createHcm(vhost, filterStateTestConfigs(STATEFUL_2)));

    // LDS 1.
    xdsClient.deliverLdsUpdate(chainA, chainDefault);
    verifyServerStarted(serverStart);
    ImmutableList<StatefulFilter> lds1Snapshot = statefulFilterProvider.getAllInstances();
    assertWithMessage("LDS 1: expected to create filter instances").that(lds1Snapshot).hasSize(2);
    // Naming: lds<LDS#>Chain<name>Filter<name#>
    StatefulFilter lds1ChainAFilter1 = lds1Snapshot.get(0);
    StatefulFilter lds1ChainDefaultFilter2 = lds1Snapshot.get(1);

    // Shutdown.
    xdsServerWrapper.shutdown();
    assertThat(xdsServerWrapper.isShutdown()).isTrue();
    assertThat(xdsClient.isShutDown()).isTrue();
    // Verify shutdown.
    assertThat(lds1ChainAFilter1.isShutdown()).isTrue();
    assertThat(lds1ChainDefaultFilter2.isShutdown()).isTrue();
  }

  /**
   * Verifies that filter instances are NOT shutdown on RDS_RESOURCE_NAME not found.
   */
  @Test
  public void filterState_shutdown_noShutdownOnRdsNotFound() throws Exception {
    StatefulFilter.Provider statefulFilterProvider = new StatefulFilter.Provider();
    FilterRegistry filterRegistry = filterStateTestFilterRegistry(statefulFilterProvider);
    SettableFuture<Server> serverStart = filterStateTestStartServer(filterRegistry);

    String rdsName = "rds.example.com";
    // Test a normal chain and the default chain, as it's handled separately.
    FilterChain chainA = createFilterChain("chain_a",
        createHcmForRds(rdsName, filterStateTestConfigs(STATEFUL_1)));
    FilterChain chainDefault = createFilterChain("chain_default",
        createHcmForRds(rdsName, filterStateTestConfigs(STATEFUL_2)));

    xdsClient.deliverLdsUpdate(chainA, chainDefault);
    xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);
    verify(listener, never()).onServing();
    // Filters are staged and created when the selector is published after RDS resolves.
    assertWithMessage("LDS 1: expected no filter instances before RDS resolves")
        .that(statefulFilterProvider.getAllInstances()).isEmpty();

    // RDS 1: Standard vhost with a route.
    xdsClient.deliverRdsUpdate(rdsName, filterStateTestVhost());
    verifyServerStarted(serverStart);
    ImmutableList<StatefulFilter> rds1Snapshot = statefulFilterProvider.getAllInstances();
    assertWithMessage("RDS 1: expected to create filter instances").that(rds1Snapshot).hasSize(2);
    // Naming: rds<RDS#>Chain<name>Filter<name#>
    StatefulFilter rds1ChainAFilter1 = rds1Snapshot.get(0);
    StatefulFilter rds1ChainDefaultFilter2 = rds1Snapshot.get(1);

    // RDS 2: RDS_RESOURCE_NAME not found.
    xdsClient.deliverRdsResourceNotFound(rdsName);
    assertThat(rds1ChainAFilter1.isShutdown()).isFalse();
    assertThat(rds1ChainDefaultFilter2.isShutdown()).isFalse();
  }

  @Test
  public void rdsUpdate_equalNamedAndDefaultFilterChain_updatedIndependently() throws Exception {
    String typeUrl = "type.googleapis.com/grpc.test.LifecycleFilter";
    LifecycleTestFilterProvider provider = new LifecycleTestFilterProvider(typeUrl);
    FilterRegistry registry = FilterRegistry.newRegistry()
        .register(provider, ROUTER_FILTER_PROVIDER);
    SettableFuture<Server> serverStart = filterStateTestStartServer(registry);

    String rdsName = "rds.example.com";
    HttpConnectionManager rdsHcm = createHcmForRds(
        rdsName,
        ImmutableList.of(
            new NamedFilterConfig("f1", new LifecycleFilterConfig(typeUrl, "base")),
            new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG)));
    FilterChain namedChain = FilterChain.create("same-chain", createMatch(), rdsHcm, null, null);
    FilterChain defaultChain = FilterChain.create("same-chain", createMatch(), rdsHcm, null, null);
    assertThat(namedChain).isEqualTo(defaultChain);

    xdsClient.deliverLdsUpdate(namedChain, defaultChain);
    xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);

    VirtualHost vhost1 = filterStateTestVhost(
        "vhost-1", ImmutableMap.of("f1", new LifecycleFilterConfig(typeUrl, "v1")));
    xdsClient.deliverRdsUpdate(rdsName, vhost1);
    verifyServerStarted(serverStart);

    assertThat(provider.instances).hasSize(2);
    LifecycleTestFilter namedFilter = provider.instances.get(0);
    LifecycleTestFilter defaultFilter = provider.instances.get(1);
    assertThat(namedFilter).isNotSameInstanceAs(defaultFilter);

    FilterChainSelector selector = selectorManager.getSelectorToUpdateSelector();
    AtomicReference<ServerRoutingConfig> namedRef = selector.getRoutingConfigs().get(namedChain);
    AtomicReference<ServerRoutingConfig> defaultRef = selector.getDefaultRoutingConfig();
    assertThat(namedRef).isNotSameInstanceAs(defaultRef);
    assertThat(namedRef.get().virtualHosts()).containsExactly(vhost1);
    assertThat(defaultRef.get().virtualHosts()).containsExactly(vhost1);
    assertThat(namedFilter.lastOverrideLabel()).isEqualTo("v1");
    assertThat(defaultFilter.lastOverrideLabel()).isEqualTo("v1");

    // Subsequent RDS update must update both equal chains independently without recreating filters.
    VirtualHost vhost2 = filterStateTestVhost(
        "vhost-2", ImmutableMap.of("f1", new LifecycleFilterConfig(typeUrl, "v2")));
    xdsClient.deliverRdsUpdate(rdsName, vhost2);
    assertThat(provider.instances).hasSize(2);
    assertThat(namedRef.get().virtualHosts()).containsExactly(vhost2);
    assertThat(defaultRef.get().virtualHosts()).containsExactly(vhost2);
    assertThat(namedFilter.lastOverrideLabel()).isEqualTo("v2");
    assertThat(defaultFilter.lastOverrideLabel()).isEqualTo("v2");
    assertThat(namedFilter.closedCount.get()).isEqualTo(0);
    assertThat(defaultFilter.closedCount.get()).isEqualTo(0);

    // RDS not found must transition both chains to FAILING_ROUTING_CONFIG.
    xdsClient.deliverRdsResourceNotFound(rdsName);
    assertThat(namedRef.get()).isSameInstanceAs(ServerRoutingConfig.FAILING_ROUTING_CONFIG);
    assertThat(defaultRef.get()).isSameInstanceAs(ServerRoutingConfig.FAILING_ROUTING_CONFIG);
    assertThat(namedFilter.closedCount.get()).isEqualTo(0);
    assertThat(defaultFilter.closedCount.get()).isEqualTo(0);
  }

  @Test
  public void rdsUpdate_collidingNameWithDistinctDefaultChainFilters() throws Exception {
    StatefulFilter.Provider statefulFilterProvider = new StatefulFilter.Provider();
    FilterRegistry registry = filterStateTestFilterRegistry(statefulFilterProvider);
    SettableFuture<Server> serverStart = filterStateTestStartServer(registry);

    String rdsName = "rds.example.com";
    FilterChain namedChain = createFilterChain(
        "shared-name", createHcmForRds(rdsName, filterStateTestConfigs(STATEFUL_1)));
    FilterChain defaultChain = createFilterChain(
        "shared-name", createHcmForRds(rdsName, filterStateTestConfigs(STATEFUL_2)));

    xdsClient.deliverLdsUpdate(namedChain, defaultChain);
    xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);

    VirtualHost vhost1 = filterStateTestVhost("vhost-1");
    xdsClient.deliverRdsUpdate(rdsName, vhost1);
    verifyServerStarted(serverStart);

    ImmutableList<StatefulFilter> snapshot = statefulFilterProvider.getAllInstances();
    assertThat(snapshot).hasSize(2);
    assertThat(getSelectorVhosts(namedChain)).containsExactly(vhost1);
    assertThat(selectorManager.getSelectorToUpdateSelector()
        .getDefaultRoutingConfig().get().virtualHosts()).containsExactly(vhost1);

    VirtualHost vhost2 = filterStateTestVhost("vhost-2");
    xdsClient.deliverRdsUpdate(rdsName, vhost2);
    assertThat(statefulFilterProvider.getAllInstances()).isEqualTo(snapshot);
    assertThat(getSelectorVhosts(namedChain)).containsExactly(vhost2);
    assertThat(selectorManager.getSelectorToUpdateSelector()
        .getDefaultRoutingConfig().get().virtualHosts()).containsExactly(vhost2);
  }

  @Test
  public void filterState_postSwapClose_onLdsUpdateNotFoundAndShutdown() {
    String typeUrl = "type.googleapis.com/grpc.test.PostSwapClose";
    LifecycleTestFilterProvider provider = new LifecycleTestFilterProvider(typeUrl);
    provider.onClose = filter ->
        filter.selectorAtClose.set(selectorManager.getSelectorToUpdateSelector());
    FilterRegistry registry = FilterRegistry.newRegistry()
        .register(provider, ROUTER_FILTER_PROVIDER);
    SettableFuture<Server> serverStart = filterStateTestStartServer(registry);

    VirtualHost vhost = filterStateTestVhost();
    NamedFilterConfig cfgA = new NamedFilterConfig("fA", new LifecycleFilterConfig(typeUrl, "a"));
    NamedFilterConfig cfgDef =
        new NamedFilterConfig("fDef", new LifecycleFilterConfig(typeUrl, "def"));
    NamedFilterConfig routerCfg =
        new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG);

    // LDS 1: both named and default chain active.
    xdsClient.deliverLdsUpdate(
        createFilterChain("chain_a", createHcm(vhost, ImmutableList.of(cfgA, routerCfg))),
        createFilterChain("chain_default", createHcm(vhost, ImmutableList.of(cfgDef, routerCfg))));
    verifyServerStarted(serverStart);
    FilterChainSelector selector1 = selectorManager.getSelectorToUpdateSelector();
    assertThat(provider.instances).hasSize(2);
    LifecycleTestFilter filterA = provider.instances.get(0);
    LifecycleTestFilter filterDef = provider.instances.get(1);

    // LDS 2: remove fA from chain_a; fA.close() must observe the new selector already installed.
    xdsClient.deliverLdsUpdate(
        createFilterChain("chain_a", createHcm(vhost, ImmutableList.of(routerCfg))),
        createFilterChain("chain_default", createHcm(vhost, ImmutableList.of(cfgDef, routerCfg))));
    FilterChainSelector selector2 = selectorManager.getSelectorToUpdateSelector();
    assertThat(selector2).isNotSameInstanceAs(selector1);
    assertThat(filterA.closedCount.get()).isEqualTo(1);
    assertThat(filterA.selectorAtClose.get()).isSameInstanceAs(selector2);
    assertThat(filterDef.closedCount.get()).isEqualTo(0);

    // LDS NOT_FOUND: fDef.close() must observe NO_FILTER_CHAIN already installed.
    xdsClient.deliverLdsResourceNotFound();
    assertThat(filterDef.closedCount.get()).isEqualTo(1);
    assertThat(filterDef.selectorAtClose.get())
        .isSameInstanceAs(FilterChainSelector.NO_FILTER_CHAIN);

    // Recover and shut down: close() must observe NO_FILTER_CHAIN already installed.
    xdsClient.deliverLdsUpdate(
        createFilterChain("chain_a", createHcm(vhost, ImmutableList.of(cfgA, routerCfg))), null);
    assertThat(provider.instances).hasSize(3);
    LifecycleTestFilter filterAfterRecovery = provider.instances.get(2);
    xdsServerWrapper.shutdown();
    assertThat(filterAfterRecovery.closedCount.get()).isEqualTo(1);
    assertThat(filterAfterRecovery.selectorAtClose.get())
        .isSameInstanceAs(FilterChainSelector.NO_FILTER_CHAIN);
  }

  @Test
  public void filterState_rollbackOnNewInstanceAndBuildServerInterceptorThrow() throws Exception {
    StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();
    String failingNewInstanceType = "type.googleapis.com/grpc.test.FailNewInstance";
    LifecycleTestFilterProvider failingNewInstanceProvider =
        new LifecycleTestFilterProvider(failingNewInstanceType);
    failingNewInstanceProvider.throwOnNewInstance = true;

    String buildFailType = "type.googleapis.com/grpc.test.FailBuild";
    LifecycleTestFilterProvider buildFailProvider =
        new LifecycleTestFilterProvider(buildFailType);
    buildFailProvider.throwOnOverrideLabel = "bad";

    FilterRegistry registry = FilterRegistry.newRegistry().register(
        statefulProvider, failingNewInstanceProvider, buildFailProvider, ROUTER_FILTER_PROVIDER);
    SettableFuture<Server> serverStart = filterStateTestStartServer(registry);

    VirtualHost vhost = filterStateTestVhost();
    NamedFilterConfig routerCfg =
        new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG);

    // LDS 1: establish live selector with STATEFUL_1.
    xdsClient.deliverLdsUpdate(
        createFilterChain("chain_a", createHcm(vhost, filterStateTestConfigs(STATEFUL_1))), null);
    verifyServerStarted(serverStart);
    FilterChainSelector selector1 = selectorManager.getSelectorToUpdateSelector();
    assertThat(statefulProvider.getAllInstances()).hasSize(1);
    StatefulFilter liveFilter1 = statefulProvider.getInstance(0);

    // LDS 2: STATEFUL_2 is created, then failingNewInstanceProvider.newInstance throws.
    // Newly created STATEFUL_2 must be closed; liveFilter1 and selector1 remain untouched.
    xdsClient.deliverLdsUpdate(
        createFilterChain("chain_a", createHcm(vhost, ImmutableList.of(
            new NamedFilterConfig(STATEFUL_1, new Config(STATEFUL_1)),
            new NamedFilterConfig(STATEFUL_2, new Config(STATEFUL_2)),
            new NamedFilterConfig(
                "fail_new", new LifecycleFilterConfig(failingNewInstanceType, "x")),
            routerCfg))),
        null);
    assertThat(statefulProvider.getAllInstances()).hasSize(2);
    assertThat(statefulProvider.getInstance(1).isShutdown()).isTrue();
    assertThat(liveFilter1.isShutdown()).isFalse();
    assertThat(selectorManager.getSelectorToUpdateSelector()).isSameInstanceAs(selector1);

    // LDS 3: STATEFUL_2 and buildFail filter are created, then buildServerInterceptor throws.
    // Both newly created filters must be rolled back; liveFilter1 and selector1 remain untouched.
    VirtualHost vhostBadOverride = filterStateTestVhost(
        "vhost-bad",
        ImmutableMap.of("build_fail", new LifecycleFilterConfig(buildFailType, "bad")));
    xdsClient.deliverLdsUpdate(
        createFilterChain("chain_a", createHcm(vhostBadOverride, ImmutableList.of(
            new NamedFilterConfig(STATEFUL_1, new Config(STATEFUL_1)),
            new NamedFilterConfig(STATEFUL_2, new Config(STATEFUL_2)),
            new NamedFilterConfig("build_fail", new LifecycleFilterConfig(buildFailType, "ok")),
            routerCfg))),
        null);
    assertThat(statefulProvider.getAllInstances()).hasSize(3);
    assertThat(statefulProvider.getInstance(2).isShutdown()).isTrue();
    assertThat(buildFailProvider.instances).hasSize(1);
    assertThat(buildFailProvider.instances.get(0).closedCount.get()).isEqualTo(1);
    assertThat(liveFilter1.isShutdown()).isFalse();
    assertThat(selectorManager.getSelectorToUpdateSelector()).isSameInstanceAs(selector1);

    // LDS 4 + RDS 1: move chain_a to RDS with buildFail filter.
    String rdsName = "rds.rollback";
    FilterChain rdsChain1 = createFilterChain("chain_a", createHcmForRds(rdsName, ImmutableList.of(
        new NamedFilterConfig("build_fail", new LifecycleFilterConfig(buildFailType, "ok")),
        routerCfg)));
    xdsClient.deliverLdsUpdate(rdsChain1, null);
    xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);

    VirtualHost vhostGood = filterStateTestVhost(
        "vhost-good",
        ImmutableMap.of("build_fail", new LifecycleFilterConfig(buildFailType, "good")));
    xdsClient.deliverRdsUpdate(rdsName, vhostGood);
    assertThat(getSelectorVhosts(rdsChain1)).containsExactly(vhostGood);
    assertThat(liveFilter1.isShutdown()).isTrue();
    LifecycleTestFilter activeRdsFilter = buildFailProvider.instances.get(1);
    assertThat(activeRdsFilter.closedCount.get()).isEqualTo(0);

    // RDS 2: bad override throws during updateRdsRoutingConfig; savedVirtualHosts and live config
    // must remain vhostGood.
    xdsClient.deliverRdsUpdate(rdsName, vhostBadOverride);
    assertThat(getSelectorVhosts(rdsChain1)).containsExactly(vhostGood);
    assertThat(activeRdsFilter.closedCount.get()).isEqualTo(0);

    // LDS 5 referencing the same RDS must still see vhostGood (not uncommitted vhostBadOverride).
    FilterChain rdsChain2 = createFilterChain("chain_a", createHcmForRds(rdsName, ImmutableList.of(
        new NamedFilterConfig("build_fail", new LifecycleFilterConfig(buildFailType, "ok")),
        new NamedFilterConfig(STATEFUL_1, new Config(STATEFUL_1)),
        routerCfg)));
    xdsClient.deliverLdsUpdate(rdsChain2, null);
    assertThat(getSelectorVhosts(rdsChain2)).containsExactly(vhostGood);
    assertThat(activeRdsFilter.closedCount.get()).isEqualTo(0);
  }

  @Test
  public void filterState_closeResilience_allFiltersClosedAndServerTransitions() throws Exception {
    // Direct check of Filter.closeAll and Filter.closeAllAddingSuppressed exception aggregation.
    RuntimeException err1 = new RuntimeException("close-1");
    RuntimeException err3 = new RuntimeException("close-3");
    AtomicBoolean f2Closed = new AtomicBoolean();
    Filter f1 = new Filter() {
      @Override
      public void close() {
        throw err1;
      }
    };
    Filter f2 = new Filter() {
      @Override
      public void close() {
        f2Closed.set(true);
      }
    };
    Filter f3 = new Filter() {
      @Override
      public void close() {
        throw err3;
      }
    };
    RuntimeException thrown = assertThrows(
        RuntimeException.class, () -> Filter.closeAll(Arrays.asList(f1, f2, f3)));
    assertThat(thrown).isSameInstanceAs(err1);
    assertThat(f2Closed.get()).isTrue();
    assertThat(thrown.getSuppressed()).asList().containsExactly(err3);

    RuntimeException primary = new RuntimeException("primary");
    Filter selfThrowing = new Filter() {
      @Override
      public void close() {
        throw primary;
      }
    };
    Filter.closeAllAddingSuppressed(Arrays.asList(selfThrowing, f3), primary);
    assertThat(primary.getSuppressed()).asList().containsExactly(err3);

    // End-to-end server close resilience across LDS removal, LDS NOT_FOUND, and shutdown().
    String throwCloseType = "type.googleapis.com/grpc.test.ThrowClose";
    LifecycleTestFilterProvider throwCloseProvider =
        new LifecycleTestFilterProvider(throwCloseType);
    throwCloseProvider.onClose = filter -> {
      throw new RuntimeException("close boom " + filter.filterName);
    };
    StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();
    FilterRegistry registry = FilterRegistry.newRegistry()
        .register(throwCloseProvider, statefulProvider, ROUTER_FILTER_PROVIDER);
    SettableFuture<Server> serverStart = filterStateTestStartServer(registry);

    VirtualHost vhost = filterStateTestVhost();
    NamedFilterConfig throwCfg1 =
        new NamedFilterConfig("throw_1", new LifecycleFilterConfig(throwCloseType, "1"));
    NamedFilterConfig throwCfg2 =
        new NamedFilterConfig("throw_2", new LifecycleFilterConfig(throwCloseType, "2"));
    NamedFilterConfig routerCfg =
        new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG);

    // LDS 1: throwing + normal filters on both named chain and default chain.
    xdsClient.deliverLdsUpdate(
        createFilterChain("chain_a", createHcm(vhost, ImmutableList.of(
            throwCfg1, new NamedFilterConfig(STATEFUL_1, new Config(STATEFUL_1)), routerCfg))),
        createFilterChain("chain_default", createHcm(vhost, ImmutableList.of(
            throwCfg2, new NamedFilterConfig(STATEFUL_2, new Config(STATEFUL_2)), routerCfg))));
    verifyServerStarted(serverStart);
    LifecycleTestFilter throwFilter1 = throwCloseProvider.instances.get(0);
    LifecycleTestFilter throwFilter2 = throwCloseProvider.instances.get(1);
    StatefulFilter normalFilter1 = statefulProvider.getInstance(0);
    StatefulFilter normalFilter2 = statefulProvider.getInstance(1);

    // LDS 2: remove all filters from chain_a and drop default chain.
    FilterChain emptyChain =
        createFilterChain("chain_a", createHcm(vhost, ImmutableList.of(routerCfg)));
    xdsClient.deliverLdsUpdate(emptyChain, null);
    assertThat(throwFilter1.closedCount.get()).isEqualTo(1);
    assertThat(throwFilter2.closedCount.get()).isEqualTo(1);
    assertThat(normalFilter1.isShutdown()).isTrue();
    assertThat(normalFilter2.isShutdown()).isTrue();
    assertThat(getSelectorRoutingConfigs()).containsKey(emptyChain);

    // LDS 3 + NOT_FOUND: handleConfigNotFoundOrMismatch still transitions server to not serving.
    xdsClient.deliverLdsUpdate(
        createFilterChain("chain_a", createHcm(vhost, ImmutableList.of(
            throwCfg1, new NamedFilterConfig(STATEFUL_1, new Config(STATEFUL_1)), routerCfg))),
        null);
    LifecycleTestFilter throwFilter3 = throwCloseProvider.instances.get(2);
    StatefulFilter normalFilter3 = statefulProvider.getInstance(2);
    xdsClient.deliverLdsResourceNotFound();
    assertThat(throwFilter3.closedCount.get()).isEqualTo(1);
    assertThat(normalFilter3.isShutdown()).isTrue();
    assertThat(selectorManager.getSelectorToUpdateSelector())
        .isSameInstanceAs(FilterChainSelector.NO_FILTER_CHAIN);
    verify(mockServer).shutdown();
    verify(listener).onNotServing(any(StatusException.class));

    // LDS 4 + shutdown(): shutdown still completes and releases xdsClient / termination latch.
    xdsClient.deliverLdsUpdate(
        createFilterChain("chain_a", createHcm(vhost, ImmutableList.of(
            throwCfg1, new NamedFilterConfig(STATEFUL_1, new Config(STATEFUL_1)), routerCfg))),
        null);
    LifecycleTestFilter throwFilter4 = throwCloseProvider.instances.get(3);
    StatefulFilter normalFilter4 = statefulProvider.getInstance(3);
    xdsServerWrapper.shutdown();
    assertThat(throwFilter4.closedCount.get()).isEqualTo(1);
    assertThat(normalFilter4.isShutdown()).isTrue();
    assertThat(xdsClient.isShutDown()).isTrue();
    when(mockServer.awaitTermination(anyLong(), any(TimeUnit.class))).thenReturn(true);
    assertThat(xdsServerWrapper.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  public void staleRdsWatcher_ignoredAfterRewatch() throws Exception {
    StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();
    FilterRegistry registry = filterStateTestFilterRegistry(statefulProvider);
    SettableFuture<Server> serverStart = filterStateTestStartServer(registry);

    String rdsName = "rds.rewatch";
    FilterChain chainRds1 = createFilterChain(
        "chain_a", createHcmForRds(rdsName, filterStateTestConfigs(STATEFUL_1)));
    xdsClient.deliverLdsUpdate(chainRds1, null);
    xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);
    ResourceWatcher<RdsUpdate> oldWatcher = xdsClient.rdsWatchers.get(rdsName);
    assertThat(oldWatcher).isNotNull();

    VirtualHost vhost1 = filterStateTestVhost("vhost-1");
    xdsClient.deliverRdsUpdate(rdsName, vhost1);
    verifyServerStarted(serverStart);
    assertThat(getSelectorVhosts(chainRds1)).containsExactly(vhost1);

    // LDS 2 drops RDS watch (inline routes).
    VirtualHost vhostInline = filterStateTestVhost("vhost-inline");
    FilterChain chainInline = createFilterChain(
        "chain_a", createHcm(vhostInline, filterStateTestConfigs(STATEFUL_1)));
    xdsClient.deliverLdsUpdate(chainInline, null);
    assertThat(xdsClient.rdsWatchers).isEmpty();
    assertThat(getSelectorVhosts(chainInline)).containsExactly(vhostInline);

    // LDS 3 re-watches the same RDS resource name with a new watcher.
    xdsClient.setExpectedRdsCount(1);
    FilterChain chainRds2 = createFilterChain(
        "chain_a", createHcmForRds(rdsName, filterStateTestConfigs(STATEFUL_1)));
    xdsClient.deliverLdsUpdate(chainRds2, null);
    xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);
    ResourceWatcher<RdsUpdate> newWatcher = xdsClient.rdsWatchers.get(rdsName);
    assertThat(newWatcher).isNotNull();
    assertThat(newWatcher).isNotSameInstanceAs(oldWatcher);

    // Stale watcher update and ambient error must be ignored even though rdsName is watched again.
    VirtualHost vhostStale = filterStateTestVhost("vhost-stale");
    oldWatcher.onResourceChanged(StatusOr.fromValue(new RdsUpdate(ImmutableList.of(vhostStale))));
    oldWatcher.onAmbientError(Status.UNAVAILABLE.withDescription("stale error"));
    assertThat(getSelectorRoutingConfigs()).containsKey(chainInline);
    assertThat(getSelectorVhosts(chainInline)).containsExactly(vhostInline);

    // Active new watcher resolves and updates the selector.
    VirtualHost vhostNew = filterStateTestVhost("vhost-new");
    newWatcher.onResourceChanged(StatusOr.fromValue(new RdsUpdate(ImmutableList.of(vhostNew))));
    assertThat(getSelectorRoutingConfigs()).containsKey(chainRds2);
    assertThat(getSelectorVhosts(chainRds2)).containsExactly(vhostNew);
  }

  @Test
  public void maybeUpdateSelector_retriesAfterUpdateSelectorThrows_andReleasesInflightSuppliers()
      throws Exception {
    String typeUrl = "type.googleapis.com/grpc.test.RetryableBuild";
    LifecycleTestFilterProvider provider = new LifecycleTestFilterProvider(typeUrl);
    provider.throwOnOverrideLabel = "bad";
    FilterRegistry registry = FilterRegistry.newRegistry()
        .register(provider, ROUTER_FILTER_PROVIDER);
    SettableFuture<Server> serverStart = filterStateTestStartServer(registry);

    String rds1 = "rds.retry.1";
    NamedFilterConfig filterCfg =
        new NamedFilterConfig("f1", new LifecycleFilterConfig(typeUrl, "ok"));
    NamedFilterConfig routerCfg =
        new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG);
    FilterChain fc1 = createFilterChain(
        "fc1", createHcmForRds(rds1, ImmutableList.of(filterCfg, routerCfg)));
    xdsClient.deliverLdsUpdate(fc1, null);
    xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);

    // First RDS update fails inside updateSelector(); newly created filter must be rolled back.
    VirtualHost vhostBad = filterStateTestVhost(
        "vhost-bad", ImmutableMap.of("f1", new LifecycleFilterConfig(typeUrl, "bad")));
    xdsClient.deliverRdsUpdate(rds1, vhostBad);
    assertThat(provider.instances).hasSize(1);
    assertThat(provider.instances.get(0).closedCount.get()).isEqualTo(1);
    verify(listener, never()).onServing();
    assertThat(selectorManager.getSelectorToUpdateSelector()).isNull();

    // Fixed RDS update on the same resource retries updateSelector() and starts the server.
    VirtualHost vhostGood = filterStateTestVhost(
        "vhost-good", ImmutableMap.of("f1", new LifecycleFilterConfig(typeUrl, "good")));
    xdsClient.deliverRdsUpdate(rds1, vhostGood);
    verifyServerStarted(serverStart);
    assertThat(provider.instances).hasSize(2);
    assertThat(provider.instances.get(1).closedCount.get()).isEqualTo(0);
    assertThat(getSelectorVhosts(fc1)).containsExactly(vhostGood);

    // If a subsequent LDS's updateSelector() throws after RDS finishes (pendingRds empty),
    // selectorNeedsUpdate stays true so a later LDS releases the un-published SSL supplier.
    String rds2 = "rds.retry.2";
    xdsClient.setExpectedRdsCount(1);
    FilterChain fc2 = createFilterChain(
        "fc2", createHcmForRds(rds2, ImmutableList.of(filterCfg, routerCfg)));
    SslContextProviderSupplier sslSupplier2 = fc2.sslContextProviderSupplier();
    xdsClient.deliverLdsUpdate(fc2, null);
    xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);
    xdsClient.deliverRdsUpdate(rds2, vhostBad);
    assertThat(sslSupplier2.isShutdown()).isFalse();
    assertThat(getSelectorRoutingConfigs()).containsKey(fc1);

    FilterChain fc3 = createFilterChain(
        "fc3", createHcm(vhostGood, ImmutableList.of(filterCfg, routerCfg)));
    xdsClient.deliverLdsUpdate(fc3, null);
    assertThat(sslSupplier2.isShutdown()).isTrue();
    assertThat(getSelectorRoutingConfigs()).containsKey(fc3);
  }

  @Test
  public void buildInterceptor_overrideCompatibilityCheck() {
    // Distinct override class sharing ExtAuthzFilter.Provider is compatible; foreign type is not.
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
    assertThat(Filter.isCompatibleOverride(extAuthzTop, null, defaultRegistry)).isFalse();

    String primaryTypeUrl = "type.googleapis.com/grpc.test.MultiTypePrimary";
    String overrideTypeUrl = "type.googleapis.com/grpc.test.MultiTypeOverride";
    String foreignTypeUrl = "type.googleapis.com/grpc.test.ForeignType";
    LifecycleTestFilterProvider multiTypeProvider =
        new LifecycleTestFilterProvider(primaryTypeUrl, overrideTypeUrl);
    LifecycleTestFilterProvider foreignProvider =
        new LifecycleTestFilterProvider(foreignTypeUrl);
    FilterRegistry registry = FilterRegistry.newRegistry()
        .register(multiTypeProvider, foreignProvider, ROUTER_FILTER_PROVIDER);
    SettableFuture<Server> serverStart = filterStateTestStartServer(registry);

    // Distinct override config class whose typeUrl maps to the same provider.
    FilterConfig distinctOverrideVhost = new DistinctOverrideConfig(overrideTypeUrl, "vhost-ov");
    FilterConfig distinctOverrideRoute = new DistinctOverrideConfig(overrideTypeUrl, "route-ov");
    FilterConfig foreignOverride = new LifecycleFilterConfig(foreignTypeUrl, "foreign-ov");

    Route routeVhostOnly = Route.forAction(
        RouteMatch.withPathExactOnly("/svc/vhostOnly"), null, ImmutableMap.of());
    Route routeCompatibleOverride = Route.forAction(
        RouteMatch.withPathExactOnly("/svc/compatible"),
        null,
        ImmutableMap.of("f1", distinctOverrideRoute));
    Route routeForeignOverride = Route.forAction(
        RouteMatch.withPathExactOnly("/svc/foreign"),
        null,
        ImmutableMap.of("f1", foreignOverride));
    VirtualHost vhost = VirtualHost.create(
        "vhost",
        ImmutableList.of("example.com"),
        ImmutableList.of(routeVhostOnly, routeCompatibleOverride, routeForeignOverride),
        ImmutableMap.of("f1", distinctOverrideVhost));

    FilterChain chain = createFilterChain(
        "chain_a",
        createHcm(vhost, ImmutableList.of(
            new NamedFilterConfig("f1", new LifecycleFilterConfig(primaryTypeUrl, "base")),
            new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG))));
    xdsClient.deliverLdsUpdate(chain, null);
    verifyServerStarted(serverStart);

    assertThat(multiTypeProvider.instances).hasSize(1);
    LifecycleTestFilter filter = multiTypeProvider.instances.get(0);
    assertThat(filter.seenOverrides).containsExactly(
        distinctOverrideVhost, distinctOverrideRoute, null).inOrder();
  }

  @Test
  public void serverBuildContext_invalidatedAfterNormalReturnAndThrow() {
    String parentType = "type.googleapis.com/grpc.test.ServerCtxParent";
    String childType = "type.googleapis.com/grpc.test.ServerCtxChild";
    LifecycleTestFilterProvider parentProvider = new LifecycleTestFilterProvider(parentType);
    LifecycleTestFilterProvider childProvider = new LifecycleTestFilterProvider(childType);

    NamedFilterConfig parentCfg =
        new NamedFilterConfig("parent", new LifecycleFilterConfig(parentType, "p"));
    NamedFilterConfig childCfg =
        new NamedFilterConfig("child", new LifecycleFilterConfig(childType, "c"));
    NamedFilterConfig routerCfg =
        new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG);

    // ServerBuildContext.empty() returns fresh independent instances.
    ServerBuildContext empty1 = ServerBuildContext.empty();
    ServerBuildContext empty2 = ServerBuildContext.empty();
    assertThat(empty1).isNotSameInstanceAs(empty2);
    empty1.invalidate();
    assertServerBuildContextInvalidated(empty1, childCfg);
    assertThat(empty2.buildNestedInterceptorChain(ImmutableList.of())).isNull();

    AtomicReference<ServerBuildContext> normalParentCtx = new AtomicReference<>();
    AtomicReference<ServerBuildContext> normalChildCtx = new AtomicReference<>();
    AtomicReference<ServerBuildContext> throwingChildCtx = new AtomicReference<>();
    AtomicBoolean childThrows = new AtomicBoolean();
    RuntimeException childBoom = new RuntimeException("server child boom");

    childProvider.onBuild = (ctx, override) -> {
      if (childThrows.get()) {
        throwingChildCtx.set(ctx);
        throw childBoom;
      }
      normalChildCtx.set(ctx);
      return Filter.NOOP_SERVER_INTERCEPTOR;
    };

    parentProvider.onBuild = (ctx, override) -> {
      normalParentCtx.set(ctx);

      // Nested child normal return: child context invalidated immediately while parent stays open.
      childThrows.set(false);
      assertThat(ctx.buildNestedInterceptor(childCfg)).isNotNull();
      assertServerBuildContextInvalidated(normalChildCtx.get(), childCfg);

      // Nested child throw: child context invalidated in finally while parent stays open.
      childThrows.set(true);
      RuntimeException caught =
          assertThrows(RuntimeException.class, () -> ctx.buildNestedInterceptor(childCfg));
      assertThat(caught).isSameInstanceAs(childBoom);
      assertServerBuildContextInvalidated(throwingChildCtx.get(), childCfg);

      childThrows.set(false);
      return ctx.buildNestedInterceptorChain(ImmutableList.of(childCfg));
    };

    FilterRegistry registry = FilterRegistry.newRegistry()
        .register(parentProvider, childProvider, ROUTER_FILTER_PROVIDER);
    SettableFuture<Server> serverStart = filterStateTestStartServer(registry);

    VirtualHost vhost = filterStateTestVhost("vhost-ctx");
    FilterChain chain = createFilterChain(
        "chain_ctx", createHcm(vhost, ImmutableList.of(parentCfg, childCfg, routerCfg)));
    xdsClient.deliverLdsUpdate(chain, null);
    verifyServerStarted(serverStart);

    assertThat(normalParentCtx.get()).isNotNull();
    assertServerBuildContextInvalidated(normalParentCtx.get(), childCfg);

    // Top-level filter throws from buildServerInterceptor: context must still be invalidated.
    AtomicReference<ServerBuildContext> throwingParentCtx = new AtomicReference<>();
    parentProvider.onBuild = (ctx, override) -> {
      throwingParentCtx.set(ctx);
      throw new RuntimeException("server parent boom");
    };
    FilterChain chain2 = createFilterChain(
        "chain_ctx_2", createHcm(vhost, ImmutableList.of(parentCfg, childCfg, routerCfg)));
    xdsClient.deliverLdsUpdate(chain2, null);

    assertThat(throwingParentCtx.get()).isNotNull();
    assertServerBuildContextInvalidated(throwingParentCtx.get(), childCfg);
  }

  private static void assertServerBuildContextInvalidated(
      ServerBuildContext ctx, NamedFilterConfig nestedCfg) {
    assertThrows(IllegalStateException.class, () -> ctx.buildNestedInterceptor(nestedCfg));
    assertThrows(
        IllegalStateException.class,
        () -> ctx.buildNestedInterceptorChain(ImmutableList.of(nestedCfg)));
  }

  private static final class LifecycleFilterConfig implements FilterConfig {
    private final String typeUrl;
    final String label;

    LifecycleFilterConfig(String typeUrl, String label) {
      this.typeUrl = typeUrl;
      this.label = label;
    }

    @Override
    public String typeUrl() {
      return typeUrl;
    }
  }

  private static final class DistinctOverrideConfig implements FilterConfig {
    private final String typeUrl;
    final String label;

    DistinctOverrideConfig(String typeUrl, String label) {
      this.typeUrl = typeUrl;
      this.label = label;
    }

    @Override
    public String typeUrl() {
      return typeUrl;
    }
  }

  private static final class LifecycleTestFilter implements Filter {
    final String filterName;
    final AtomicInteger closedCount = new AtomicInteger();
    final AtomicReference<FilterChainSelector> selectorAtClose = new AtomicReference<>();
    final List<FilterConfig> seenOverrides = new ArrayList<>();
    private final LifecycleTestFilterProvider provider;

    LifecycleTestFilter(String filterName, LifecycleTestFilterProvider provider) {
      this.filterName = filterName;
      this.provider = provider;
    }

    @Nullable
    String lastOverrideLabel() {
      if (seenOverrides.isEmpty()) {
        return null;
      }
      FilterConfig last = seenOverrides.get(seenOverrides.size() - 1);
      if (last instanceof LifecycleFilterConfig) {
        return ((LifecycleFilterConfig) last).label;
      }
      if (last instanceof DistinctOverrideConfig) {
        return ((DistinctOverrideConfig) last).label;
      }
      return null;
    }

    @Nullable
    @Override
    public ServerInterceptor buildServerInterceptor(
        FilterConfig config, @Nullable FilterConfig overrideConfig, ServerBuildContext context) {
      if (provider.onBuild != null) {
        return provider.onBuild.apply(context, overrideConfig);
      }
      if (provider.throwOnOverrideLabel != null
          && overrideConfig instanceof LifecycleFilterConfig
          && provider.throwOnOverrideLabel.equals(((LifecycleFilterConfig) overrideConfig).label)) {
        throw new RuntimeException("buildServerInterceptor failed for " + filterName);
      }
      seenOverrides.add(overrideConfig);
      return null;
    }

    @Override
    public void close() {
      closedCount.incrementAndGet();
      if (provider.onClose != null) {
        provider.onClose.accept(this);
      }
    }
  }

  private static final class LifecycleTestFilterProvider implements Filter.Provider {
    private final String[] typeUrls;
    final List<LifecycleTestFilter> instances = new ArrayList<>();
    boolean throwOnNewInstance;
    @Nullable String throwOnOverrideLabel;
    @Nullable Consumer<LifecycleTestFilter> onClose;
    @Nullable BiFunction<ServerBuildContext, FilterConfig, ServerInterceptor> onBuild;

    LifecycleTestFilterProvider(String... typeUrls) {
      this.typeUrls = typeUrls;
    }

    @Override
    public String[] typeUrls() {
      return typeUrls;
    }

    @Override
    public boolean isServerFilter() {
      return true;
    }

    @Override
    public Filter newInstance(FilterContext context) {
      if (throwOnNewInstance) {
        throw new RuntimeException("newInstance failed for " + context.filterName());
      }
      LifecycleTestFilter filter = new LifecycleTestFilter(context.filterName(), this);
      instances.add(filter);
      return filter;
    }

    @Override
    public ConfigOrError<LifecycleFilterConfig> parseFilterConfig(
        Message rawProtoMessage, FilterConfigParseContext context) {
      return ConfigOrError.fromConfig(new LifecycleFilterConfig(typeUrls[0], "parsed"));
    }

    @Override
    public ConfigOrError<LifecycleFilterConfig> parseFilterConfigOverride(
        Message rawProtoMessage, FilterConfigParseContext context) {
      return ConfigOrError.fromConfig(new LifecycleFilterConfig(typeUrls[0], "parsed-override"));
    }
  }

  private FilterRegistry filterStateTestFilterRegistry(
      StatefulFilter.Provider statefulFilterProvider) {
    return FilterRegistry.newRegistry().register(statefulFilterProvider, ROUTER_FILTER_PROVIDER);
  }

  private SettableFuture<Server> filterStateTestStartServer(FilterRegistry filterRegistry) {
    xdsServerWrapper = new XdsServerWrapper("0.0.0.0:1", mockBuilder, listener,
        selectorManager, new FakeXdsClientPoolFactory(xdsClient),
        XdsServerTestHelper.RAW_BOOTSTRAP, filterRegistry,
        executor.getScheduledExecutorService());
    SettableFuture<Server> serverStart = SettableFuture.create();
    scheduleServerStart(xdsServerWrapper, serverStart);
    return serverStart;
  }

  private static ImmutableList<NamedFilterConfig> filterStateTestConfigs(String... names) {
    ImmutableList.Builder<NamedFilterConfig> result = ImmutableList.builder();
    for (String name : names) {
      result.add(new NamedFilterConfig(name, new StatefulFilter.Config(name)));
    }
    result.add(new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG));
    return result.build();
  }

  private static Route filterStateTestRoute(ImmutableMap<String, FilterConfig> perRouteOverrides) {
    // Standard basic route for filterState tests.
    return Route.forAction(
        RouteMatch.withPathExactOnly("/grpc.test.HelloService/SayHello"), null, perRouteOverrides);
  }

  private static VirtualHost filterStateTestVhost() {
    return filterStateTestVhost("stateful-vhost", NO_FILTER_OVERRIDES);
  }

  private static VirtualHost filterStateTestVhost(String name) {
    return filterStateTestVhost(name, NO_FILTER_OVERRIDES);
  }

  private static VirtualHost filterStateTestVhost(
      String name, ImmutableMap<String, FilterConfig> perRouteOverrides) {
    return VirtualHost.create(
        name,
        ImmutableList.of("stateful.test.example.com"),
        ImmutableList.of(filterStateTestRoute(perRouteOverrides)),
        NO_FILTER_OVERRIDES);
  }

  // End filter state tests.

  private void verifyServerStarted(SettableFuture<Server> serverStart) {
    try {
      serverStart.get(5, TimeUnit.SECONDS);
    } catch (InterruptedException | ExecutionException | TimeoutException e) {
      throw new AssertionError("serverStart future failed to resolve within the timeout", e);
    }
    verify(listener).onServing();
    try {
      verify(mockServer).start();
    } catch (IOException e) {
      throw new AssertionError("mockServer.start() shouldn't throw", e);
    }
  }

  private Map<FilterChain, AtomicReference<ServerRoutingConfig>> getSelectorRoutingConfigs() {
    return selectorManager.getSelectorToUpdateSelector().getRoutingConfigs();
  }

  private ServerRoutingConfig getSelectorRoutingConfig(FilterChain fc) {
    return getSelectorRoutingConfigs().get(fc).get();
  }

  private ImmutableList<VirtualHost> getSelectorVhosts(FilterChain fc) {
    return getSelectorRoutingConfig(fc).virtualHosts();
  }

  public static void scheduleServerStart(
      XdsServerWrapper xdsServerWrapper, SettableFuture<Server> serverStart) {
    Executors.newSingleThreadExecutor().execute(() -> {
      try {
        serverStart.set(xdsServerWrapper.start());
      } catch (Exception e) {
        serverStart.setException(e);
      }
    });
  }

  private static FilterChain createFilterChain(String name, HttpConnectionManager hcm) {
    return createFilterChain(name, hcm, createMatch());
  }

  private static FilterChain createFilterChain(
      String name, HttpConnectionManager hcm, FilterChainMatch filterChainMatch) {
    TlsContextManager tlsContextManager = mock(TlsContextManager.class);
    return FilterChain.create(name, filterChainMatch, hcm, createTls(), tlsContextManager);
  }

  private static VirtualHost createVirtualHost(String name) {
    return VirtualHost.create(
            name, Collections.singletonList("auth"), new ArrayList<Route>(),
            ImmutableMap.<String, FilterConfig>of());
  }

  private static HttpConnectionManager createHcm(
      VirtualHost vhost, List<NamedFilterConfig> filterConfigs) {
    return HttpConnectionManager.forVirtualHosts(0L, ImmutableList.of(vhost), filterConfigs);
  }

  private static HttpConnectionManager createHcmForRds(
      String name, List<NamedFilterConfig> filterConfigs) {
    return HttpConnectionManager.forRdsName(0L, name, filterConfigs);
  }

  private static HttpConnectionManager createRds(String name) {
    NamedFilterConfig config =
        new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG);
    return createHcmForRds(name, ImmutableList.of(config));
  }

  /**
   * Returns the least-specific match-all Filter Chain Match.
   */
  static FilterChainMatch createMatch() {
    return FilterChainMatch.create(
        0,
        ImmutableList.of(),
        ImmutableList.of(),
        ImmutableList.of(),
        EnvoyServerProtoData.ConnectionSourceType.ANY,
        ImmutableList.of(),
        ImmutableList.of(),
        "");
  }

  private static FilterChainMatch createMatchSrcIp(String srcCidr) {
    String[] srcParts = srcCidr.split("/", 2);
    InetAddress ip = InetAddresses.forString(srcParts[0]);
    Integer subnetMask = Integer.valueOf(srcParts[1], 10);
    return FilterChainMatch.create(
        0,
        ImmutableList.of(),
        ImmutableList.of(),
        ImmutableList.of(CidrRange.create(ip, subnetMask)),
        EnvoyServerProtoData.ConnectionSourceType.ANY,
        ImmutableList.of(),
        ImmutableList.of(),
        "");
  }

  private static ServerRoutingConfig createRoutingConfig(String path, String domain) {
    return createRoutingConfig(path, domain, null);
  }

  private static ServerRoutingConfig createRoutingConfig(
      String path, String domain, Route.RouteAction action) {
    RouteMatch routeMatch =
        RouteMatch.create(
            PathMatcher.fromPath(path, true),
            Collections.<HeaderMatcher>emptyList(), null);
    VirtualHost virtualHost  = VirtualHost.create(
        "v1", Collections.singletonList(domain),
        Arrays.asList(Route.forAction(routeMatch, action,
            ImmutableMap.<String, FilterConfig>of())),
        Collections.<String, FilterConfig>emptyMap());
    return ServerRoutingConfig.create(ImmutableList.<VirtualHost>of(virtualHost),
        ImmutableMap.<Route, ServerInterceptor>of()
    );
  }

  private static MethodDescriptor<Void, Void> createMethod(String path) {
    return MethodDescriptor.<Void, Void>newBuilder()
            .setType(MethodDescriptor.MethodType.UNKNOWN)
            .setFullMethodName(path)
            .setRequestMarshaller(TestMethodDescriptors.voidMarshaller())
            .setResponseMarshaller(TestMethodDescriptors.voidMarshaller())
            .build();
  }

  static EnvoyServerProtoData.DownstreamTlsContext createTls() {
    return CommonTlsContextTestsUtil.buildTestInternalDownstreamTlsContext("CERT1", "VA1");
  }

  @Test
  public void childChannelConfigurator_passedToXdsClientPool() {
    ChannelConfigurator configurator = builder -> { };
    XdsClientPoolFactory mockPoolFactory = mock(XdsClientPoolFactory.class);
    @SuppressWarnings("unchecked")
    ObjectPool<XdsClient> mockPool = mock(ObjectPool.class);
    when(mockPool.getObject()).thenReturn(xdsClient);
    when(mockPoolFactory.getOrCreate(any(), any(), any(), any())).thenReturn(mockPool);

    XdsServerWrapper serverWrapper = new XdsServerWrapper(
        "0.0.0.0:1", mockBuilder, listener, selectorManager, mockPoolFactory,
        XdsServerTestHelper.RAW_BOOTSTRAP, null, filterRegistry,
        new FixedObjectPool<>(executor.getScheduledExecutorService()), configurator);

    Executors.newSingleThreadExecutor().execute(() -> {
      try {
        serverWrapper.start();
      } catch (IOException ex) {
        // ignore
      }
    });

    verify(mockPoolFactory, timeout(5000)).getOrCreate(
        any(), any(), any(), eq(configurator));
    serverWrapper.shutdownNow();
  }

  @Test
  public void compositeFilter_wrongSideNestedFilter_notInstantiated_andMatchedRpcFailsUnavailable()
      throws Exception {
    String clientOnlyType = "type.googleapis.com/grpc.test.ClientOnlyFilter";
    AtomicInteger clientOnlyNewInstanceCount = new AtomicInteger();
    Filter.Provider clientOnlyProvider = new Filter.Provider() {
      @Override
      public String[] typeUrls() {
        return new String[] {clientOnlyType};
      }

      @Override
      public boolean isClientFilter() {
        return true;
      }

      @Override
      public Filter newInstance(FilterContext context) {
        clientOnlyNewInstanceCount.incrementAndGet();
        throw new AssertionError("Client-only filter must never be instantiated on server");
      }

      @Override
      public ConfigOrError<FilterConfig> parseFilterConfig(
          Message rawProtoMessage, FilterConfigParseContext context) {
        return ConfigOrError.fromConfig(() -> clientOnlyType);
      }

      @Override
      public ConfigOrError<FilterConfig> parseFilterConfigOverride(
          Message rawProtoMessage, FilterConfigParseContext context) {
        return ConfigOrError.fromConfig(() -> clientOnlyType);
      }
    };

    try (PropertyScope unused = withSystemProperty(COMPOSITE_FLAG, "true")) {
      StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();
      CompositeFilter.Provider compositeProvider = new CompositeFilter.Provider();
      FilterRegistry registry = FilterRegistry.newRegistry().register(
          compositeProvider, clientOnlyProvider, statefulProvider, ROUTER_FILTER_PROVIDER);

      Any clientOnlyAny = Any.newBuilder().setTypeUrl(clientOnlyType).build();
      Any statefulAny = Any.newBuilder().setTypeUrl(StatefulFilter.DEFAULT_TYPE_URL).build();

      CompositeFilterConfig topComposite = parseComposite(registry, compositeAny(matcherList(
          headerMatcher("x-case", "lds-wrong", execute("cli-lds", clientOnlyAny)),
          headerMatcher("x-case", "lds-chain", executeChain(
              statefulChild("sf-in-wrong-chain", StatefulFilter.DEFAULT_TYPE_URL),
              child("cli-chain", clientOnlyAny))),
          headerMatcher("x-case", "lds-zero", executeSampled("cli-zero", 0, clientOnlyAny)),
          headerMatcher("x-case", "lds-ok", execute("sf-good", statefulAny)))));
      CompositeFilterConfig rdsOverride = parseCompositeOverride(registry,
          perRouteAnyRunning(executeChain(
              statefulChild("sf-rds-wrong-chain", StatefulFilter.DEFAULT_TYPE_URL),
              child("cli-rds", clientOnlyAny))));

      SettableFuture<Server> serverStart = filterStateTestStartServer(registry);
      String rdsName = "rds.wrong.side";
      FilterChain chain = createFilterChain("chain_wrong_side", createHcmForRds(rdsName,
          ImmutableList.of(
              new NamedFilterConfig("comp", topComposite),
              new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG))));
      xdsClient.deliverLdsUpdate(chain, null);
      xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);

      Route route1 = Route.forNonForwardingAction(
          RouteMatch.withPathExactOnly("/svc/r1"), ImmutableMap.of());
      Route route2RdsOverride = Route.forNonForwardingAction(
          RouteMatch.withPathExactOnly("/svc/r2"), ImmutableMap.of("comp", rdsOverride));
      VirtualHost vhost = VirtualHost.create(
          "vh-wrong-side",
          ImmutableList.of("example.com"),
          ImmutableList.of(route1, route2RdsOverride),
          ImmutableMap.of());
      xdsClient.deliverRdsUpdate(rdsName, vhost);
      verifyServerStarted(serverStart);

      // Client-only filter was never instantiated; only the valid server-side child was created.
      assertThat(clientOnlyNewInstanceCount.get()).isEqualTo(0);
      assertThat(statefulProvider.getAllInstances()).hasSize(1);

      ServerRoutingConfig routingConfig = getSelectorRoutingConfigs().get(chain).get();
      ServerInterceptor r1Interceptor = routingConfig.interceptors().get(route1);
      ServerInterceptor r2Interceptor = routingConfig.interceptors().get(route2RdsOverride);

      // LDS wrong-side singleton -> UNAVAILABLE.
      assertServerCallOutcome(r1Interceptor, "svc/r1", headers("x-case", "lds-wrong"),
          Status.Code.UNAVAILABLE, "Filter cli-lds is not supported on server side");
      // LDS [supported, wrong-side] chain -> UNAVAILABLE.
      assertServerCallOutcome(r1Interceptor, "svc/r1", headers("x-case", "lds-chain"),
          Status.Code.UNAVAILABLE, "Filter cli-chain is not supported on server side");
      // LDS wrong-side with sample_percent=0 -> OK passthrough!
      assertServerCallOutcome(r1Interceptor, "svc/r1", headers("x-case", "lds-zero"),
          Status.Code.OK, null);
      // LDS valid server child -> OK.
      assertServerCallOutcome(r1Interceptor, "svc/r1", headers("x-case", "lds-ok"),
          Status.Code.OK, null);
      // RDS override [supported, wrong-side] chain -> UNAVAILABLE.
      assertServerCallOutcome(r2Interceptor, "svc/r2", new Metadata(),
          Status.Code.UNAVAILABLE, "Filter cli-rds is not supported on server side");

      assertThat(clientOnlyNewInstanceCount.get()).isEqualTo(0);
    }
  }

  @Test
  public void compositeFilter_rdsNotFound_closesRdsOnlyNestedPostSwap_andKeepsHcmAlive()
      throws Exception {
    try (PropertyScope unused = withSystemProperty(COMPOSITE_FLAG, "true")) {
      String rdsOnlyType = "type.googleapis.com/grpc.test.RdsOnlyNestedFilter";
      StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();
      LifecycleTestFilterProvider rdsOnlyProvider = new LifecycleTestFilterProvider(rdsOnlyType);
      CompositeFilter.Provider compositeProvider = new CompositeFilter.Provider();
      FilterRegistry registry = FilterRegistry.newRegistry().register(
          compositeProvider, statefulProvider, rdsOnlyProvider, ROUTER_FILTER_PROVIDER);

      Any rdsOnlyAny = Any.newBuilder().setTypeUrl(rdsOnlyType).build();
      Any statefulAny = Any.newBuilder().setTypeUrl(StatefulFilter.DEFAULT_TYPE_URL).build();

      CompositeFilterConfig hcmComposite = parseComposite(registry, compositeAnyRunning(
          execute("hcm_nested", statefulAny)));
      CompositeFilterConfig rdsOverride = parseCompositeOverride(registry, perRouteAnyRunning(
          executeChain(
              child("hcm_nested", statefulAny),
              child("rds_only_nested", rdsOnlyAny))));

      SettableFuture<Server> serverStart = filterStateTestStartServer(registry);
      String rdsName = "rds.reconcile";
      ImmutableList<NamedFilterConfig> hcmFilters = ImmutableList.of(
          new NamedFilterConfig("top_hcm", new Config("top_hcm")),
          new NamedFilterConfig("comp", hcmComposite),
          new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG));
      FilterChain namedChain = createFilterChain("chain_a", createHcmForRds(rdsName, hcmFilters));
      FilterChain defaultChain =
          createFilterChain("chain_default", createHcmForRds(rdsName, hcmFilters));

      xdsClient.deliverLdsUpdate(namedChain, defaultChain);
      xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);

      VirtualHost rdsVhost = filterStateTestVhost("vh-rds", ImmutableMap.of("comp", rdsOverride));
      xdsClient.deliverRdsUpdate(rdsName, rdsVhost);
      verifyServerStarted(serverStart);

      // 4 StatefulFilters (top_hcm + hcm_nested on named & default) + 2 rds_only_nested.
      assertThat(statefulProvider.getAllInstances()).hasSize(4);
      assertThat(rdsOnlyProvider.instances).hasSize(2);
      LifecycleTestFilter namedRdsOnly = rdsOnlyProvider.instances.get(0);
      LifecycleTestFilter defaultRdsOnly = rdsOnlyProvider.instances.get(1);
      for (StatefulFilter sf : statefulProvider.getAllInstances()) {
        assertThat(sf.isShutdown()).isFalse();
      }
      assertThat(namedRdsOnly.closedCount.get()).isEqualTo(0);
      assertThat(defaultRdsOnly.closedCount.get()).isEqualTo(0);

      // Record both chains' live routingConfigRef at the exact instant rds_only_nested.close()
      // executes on RDS resource-not-found (savedVirtualHosts == null).
      AtomicReference<ServerRoutingConfig> namedRef =
          selectorManager.getSelectorToUpdateSelector().getRoutingConfigs().get(namedChain);
      AtomicReference<ServerRoutingConfig> defaultRef =
          selectorManager.getSelectorToUpdateSelector().getDefaultRoutingConfig();
      List<ServerRoutingConfig> namedConfigAtClose = new ArrayList<>();
      List<ServerRoutingConfig> defaultConfigAtClose = new ArrayList<>();
      rdsOnlyProvider.onClose = closed -> {
        namedConfigAtClose.add(namedRef.get());
        defaultConfigAtClose.add(defaultRef.get());
      };

      xdsClient.deliverRdsResourceNotFound(rdsName);

      // Post-swap invariant: FAILING_ROUTING_CONFIG was published BEFORE closing RDS-only filters.
      assertThat(namedRdsOnly.closedCount.get()).isEqualTo(1);
      assertThat(defaultRdsOnly.closedCount.get()).isEqualTo(1);
      assertThat(namedConfigAtClose).containsExactly(
          ServerRoutingConfig.FAILING_ROUTING_CONFIG, ServerRoutingConfig.FAILING_ROUTING_CONFIG);
      assertThat(defaultConfigAtClose).containsExactly(
          ServerRoutingConfig.FAILING_ROUTING_CONFIG, ServerRoutingConfig.FAILING_ROUTING_CONFIG);

      // HCM top-level and HCM-nested filters remain ALIVE on both named and default chains!
      for (StatefulFilter sf : statefulProvider.getAllInstances()) {
        assertThat(sf.isShutdown()).isFalse();
      }

      // Subsequent RDS recovery re-instantiates rds_only_nested while reusing HCM filters.
      rdsOnlyProvider.onClose = null;
      xdsClient.deliverRdsUpdate(rdsName, rdsVhost);
      assertThat(statefulProvider.getAllInstances()).hasSize(4);
      assertThat(rdsOnlyProvider.instances).hasSize(4);
      assertThat(rdsOnlyProvider.instances.get(2).closedCount.get()).isEqualTo(0);
      assertThat(rdsOnlyProvider.instances.get(3).closedCount.get()).isEqualTo(0);

      // Server shutdown closes all remaining HCM + RDS-nested filters.
      xdsServerWrapper.shutdown();
      for (StatefulFilter sf : statefulProvider.getAllInstances()) {
        assertThat(sf.isShutdown()).isTrue();
      }
      assertThat(rdsOnlyProvider.instances.get(2).closedCount.get()).isEqualTo(1);
      assertThat(rdsOnlyProvider.instances.get(3).closedCount.get()).isEqualTo(1);
    }
  }

  @Test
  public void rdsUpdate_throwOnSecondChain_rollsBackFirstChainAndPreservesSavedVirtualHosts()
      throws Exception {
    try (PropertyScope unused = withSystemProperty(COMPOSITE_FLAG, "true")) {
      String chain1NestedType = "type.googleapis.com/grpc.test.Chain1Nested";
      String chain2FailType = "type.googleapis.com/grpc.test.Chain2Fail";
      LifecycleTestFilterProvider chain1NestedProvider =
          new LifecycleTestFilterProvider(chain1NestedType);
      LifecycleTestFilterProvider chain2FailProvider =
          new LifecycleTestFilterProvider(chain2FailType);
      chain2FailProvider.throwOnOverrideLabel = "boom-on-chain2";

      FilterRegistry registry = FilterRegistry.newRegistry().register(
          new CompositeFilter.Provider(),
          chain1NestedProvider,
          chain2FailProvider,
          ROUTER_FILTER_PROVIDER);

      Any chain1NestedAny = Any.newBuilder().setTypeUrl(chain1NestedType).build();
      CompositeFilterConfig compInitial = parseComposite(registry, compositeAny(matcherList(
          headerMatcher("x-k", "1", skip()))));
      CompositeFilterConfig compWithNewChild = parseCompositeOverride(registry,
          perRouteAnyRunning(execute("c1_new_nested", chain1NestedAny)));

      SettableFuture<Server> serverStart = filterStateTestStartServer(registry);
      String rdsName = "rds.two.chains";
      FilterChain chain1 = createFilterChain("chain_1", createHcmForRds(rdsName, ImmutableList.of(
          new NamedFilterConfig("comp", compInitial),
          new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG))),
          createMatchSrcIp("10.0.0.1/32"));
      FilterChain chain2 = createFilterChain("chain_2", createHcmForRds(rdsName, ImmutableList.of(
          new NamedFilterConfig("f2", new LifecycleFilterConfig(chain2FailType, "ok")),
          new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG))),
          createMatchSrcIp("10.0.0.2/32"));

      xdsClient.deliverLdsUpdate(ImmutableList.of(chain1, chain2), null);
      xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);

      // Initial valid RDS update v1 succeeds on both chains.
      VirtualHost vhost1 = filterStateTestVhost("vh-v1");
      xdsClient.deliverRdsUpdate(rdsName, vhost1);
      verifyServerStarted(serverStart);
      assertThat(getSelectorVhosts(chain1)).containsExactly(vhost1);
      assertThat(getSelectorVhosts(chain2)).containsExactly(vhost1);
      assertThat(chain1NestedProvider.instances).isEmpty();

      // RDS update v2: chain1 stages a brand-new nested filter (c1_new_nested) and succeeds,
      // then chain2's f2 throws during buildServerInterceptor!
      VirtualHost vhost2Bad = filterStateTestVhost("vh-v2-bad", ImmutableMap.of(
          "comp", compWithNewChild,
          "f2", new LifecycleFilterConfig(chain2FailType, "boom-on-chain2")));
      xdsClient.deliverRdsUpdate(rdsName, vhost2Bad);

      // Chain 1's newly created filter was rolled back (closed), BOTH chains still publish vhost1,
      // and savedVirtualHosts was NOT mutated to vhost2Bad!
      assertThat(chain1NestedProvider.instances).hasSize(1);
      assertThat(chain1NestedProvider.instances.get(0).closedCount.get()).isEqualTo(1);
      assertThat(getSelectorVhosts(chain1)).containsExactly(vhost1);
      assertThat(getSelectorVhosts(chain2)).containsExactly(vhost1);

      // Prove savedVirtualHosts stayed at vhost1: delivering a new LDS referencing the same rdsName
      // (with only chain1) must publish vhost1, NOT the uncommitted vhost2Bad!
      FilterChain chain1Only = createFilterChain("chain_1", createHcmForRds(rdsName,
          ImmutableList.of(
              new NamedFilterConfig("comp", compInitial),
              new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG))),
          createMatchSrcIp("10.0.0.1/32"));
      xdsClient.deliverLdsUpdate(chain1Only, null);
      assertThat(getSelectorVhosts(chain1Only)).containsExactly(vhost1);
      assertThat(chain1NestedProvider.instances).hasSize(1);
    }
  }

  @Test
  public void rdsAmbientError_andLifecycleEdgeGuards() throws Exception {
    // 1. shutdown() before start() (when discoveryState == null) completes cleanly without NPE.
    XdsServerWrapper unstartedWrapper = new XdsServerWrapper("0.0.0.0:1", mockBuilder, listener,
        selectorManager, new FakeXdsClientPoolFactory(xdsClient),
        XdsServerTestHelper.RAW_BOOTSTRAP, filterRegistry,
        executor.getScheduledExecutorService());
    unstartedWrapper.shutdown();
    assertThat(unstartedWrapper.isShutdown()).isTrue();

    // 2. handleConfigNotFoundOrMismatch() while isServing == false reports onNotServing cleanly.
    StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();
    SettableFuture<Server> serverStart =
        filterStateTestStartServer(filterStateTestFilterRegistry(statefulProvider));
    xdsClient.deliverLdsResourceNotFound();
    verify(listener).onNotServing(any(StatusException.class));
    assertThat(statefulProvider.getAllInstances()).isEmpty();

    // 3. Deliver valid LDS + RDS -> server starts serving with active filter.
    String rdsName = "rds.ambient";
    FilterChain chain = createFilterChain("chain_ambient",
        createHcmForRds(rdsName, filterStateTestConfigs("sf_ambient")));
    xdsClient.deliverLdsUpdate(chain, null);
    xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);
    VirtualHost vhost = filterStateTestVhost("vh-ambient");
    xdsClient.deliverRdsUpdate(rdsName, vhost);
    verifyServerStarted(serverStart);
    assertThat(statefulProvider.getAllInstances()).hasSize(1);
    StatefulFilter liveFilter = statefulProvider.getInstance(0);
    assertThat(liveFilter.isShutdown()).isFalse();

    // 4. RouteDiscoveryState.onAmbientError() must NOT clear savedVirtualHosts, disrupt routing,
    //    or close active filters (unlike onResourceChanged(StatusOr.fromStatus(...))).
    ResourceWatcher<RdsUpdate> rdsWatcher = xdsClient.rdsWatchers.get(rdsName);
    rdsWatcher.onAmbientError(Status.UNAVAILABLE.withDescription("transient control-plane blip"));
    assertThat(getSelectorVhosts(chain)).containsExactly(vhost);
    assertThat(liveFilter.isShutdown()).isFalse();

    // 5. In contrast, onResourceChanged(error) transitions routing to FAILING_ROUTING_CONFIG while
    //    keeping HCM top-level filter alive.
    xdsClient.deliverRdsResourceNotFound(rdsName);
    assertThat(getSelectorRoutingConfig(chain))
        .isSameInstanceAs(ServerRoutingConfig.FAILING_ROUTING_CONFIG);
    assertThat(liveFilter.isShutdown()).isFalse();
  }

  @Test
  public void compositeFilter_sharedFilterStateKey_andMultipleCompositesInHcm() throws Exception {
    try (PropertyScope unused = withSystemProperty(COMPOSITE_FLAG, "true")) {
      List<String> order = new ArrayList<>();
      String tagType = "type.googleapis.com/grpc.test.ServerTagFilter";
      Filter.Provider tagProvider = new Filter.Provider() {
        @Override
        public String[] typeUrls() {
          return new String[] {tagType};
        }

        @Override
        public boolean isServerFilter() {
          return true;
        }

        @Override
        public Filter newInstance(FilterContext context) {
          final String name = context.filterName();
          return new Filter() {
            @Override
            public ServerInterceptor buildServerInterceptor(
                FilterConfig cfg, @Nullable FilterConfig override, ServerBuildContext ctx) {
              return new ServerInterceptor() {
                @Override
                public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                    ServerCall<ReqT, RespT> call,
                    Metadata headers,
                    ServerCallHandler<ReqT, RespT> next) {
                  order.add(name);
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

      StatefulFilter.Provider statefulProvider = new StatefulFilter.Provider();
      FilterRegistry registry = FilterRegistry.newRegistry().register(
          new CompositeFilter.Provider(),
          statefulProvider,
          tagProvider,
          ROUTER_FILTER_PROVIDER);

      Any statefulAny = Any.newBuilder().setTypeUrl(StatefulFilter.DEFAULT_TYPE_URL).build();
      Any tagAny = Any.newBuilder().setTypeUrl(tagType).build();

      CompositeFilterConfig comp1 = parseComposite(registry, compositeAnyRunning(
          execute("c1_tag", tagAny)));
      CompositeFilterConfig comp2 = parseComposite(registry, compositeAnyRunning(
          execute("c2_tag", tagAny)));
      CompositeFilterConfig comp1RdsOverride = parseCompositeOverride(registry, perRouteAnyRunning(
          executeChain(
              child("shared_sf", statefulAny),
              child("c1_override_tag", tagAny))));

      SettableFuture<Server> serverStart = filterStateTestStartServer(registry);
      String rdsName = "rds.multi.comp";
      FilterChain chain = createFilterChain("chain_multi", createHcmForRds(rdsName,
          ImmutableList.of(
              new NamedFilterConfig("shared_sf", new Config("shared_sf")),
              new NamedFilterConfig("comp1", comp1),
              new NamedFilterConfig("comp2", comp2),
              new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG))));
      xdsClient.deliverLdsUpdate(chain, null);
      xdsClient.awaitRds(FakeXdsClient.DEFAULT_TIMEOUT);

      Route route = filterStateTestRoute(ImmutableMap.of("comp1", comp1RdsOverride));
      VirtualHost vhost1 = VirtualHost.create(
          "vh-multi",
          ImmutableList.of("example.com"),
          ImmutableList.of(route),
          NO_FILTER_OVERRIDES);
      xdsClient.deliverRdsUpdate(rdsName, vhost1);
      verifyServerStarted(serverStart);

      // Shared filterStateKey ("shared_sf") between top-level HCM and RDS-override nested child
      // creates exactly ONE instance.
      assertThat(statefulProvider.getAllInstances()).hasSize(1);
      StatefulFilter shared = statefulProvider.getInstance(0);
      assertThat(shared.isShutdown()).isFalse();

      // Both composites execute in order; override targets comp1 independently of comp2.
      ServerInterceptor routeInterceptor =
          getSelectorRoutingConfig(chain).interceptors().get(route);
      assertServerCallOutcome(routeInterceptor, "grpc.test.HelloService/SayHello",
          new Metadata(), Status.Code.OK, null);
      assertThat(order).containsExactly("c1_override_tag", "c2_tag").inOrder();

      // Removing RDS override reference keeps shared_sf alive (still referenced by top-level HCM).
      xdsClient.deliverRdsUpdate(rdsName, filterStateTestVhost("vh-no-override"));
      assertThat(statefulProvider.getAllInstances()).hasSize(1);
      assertThat(shared.isShutdown()).isFalse();

      // Removing top-level HCM reference too -> shared_sf is now closed!
      FilterChain chainWithoutShared = createFilterChain("chain_multi", createHcmForRds(rdsName,
          ImmutableList.of(
              new NamedFilterConfig("comp1", comp1),
              new NamedFilterConfig("comp2", comp2),
              new NamedFilterConfig(ROUTER_FILTER_INSTANCE_NAME, RouterFilter.ROUTER_CONFIG))));
      xdsClient.deliverLdsUpdate(chainWithoutShared, null);
      assertThat(shared.isShutdown()).isTrue();
    }
  }

  private static void assertServerCallOutcome(
      ServerInterceptor interceptor,
      String methodFullName,
      Metadata requestHeaders,
      Status.Code expectedCode,
      @Nullable String expectedDescription) {
    AtomicReference<Status> closedStatus = new AtomicReference<>();
    AtomicBoolean nextCalled = new AtomicBoolean();
    MethodDescriptor<Void, Void> method = createMethod(methodFullName);
    ServerCall<Void, Void> call = new ServerCall<Void, Void>() {
      @Override
      public void request(int numMessages) {}

      @Override
      public void sendHeaders(Metadata headers) {}

      @Override
      public void sendMessage(Void message) {}

      @Override
      public void close(Status status, Metadata trailers) {
        closedStatus.set(status);
      }

      @Override
      public boolean isCancelled() {
        return false;
      }

      @Override
      public MethodDescriptor<Void, Void> getMethodDescriptor() {
        return method;
      }

      @Override
      public String getAuthority() {
        return "example.com";
      }
    };
    ServerCallHandler<Void, Void> next = (c, h) -> {
      nextCalled.set(true);
      return new ServerCall.Listener<Void>() {};
    };
    interceptor.interceptCall(call, requestHeaders, next);
    if (expectedCode == Status.Code.OK) {
      assertThat(closedStatus.get()).isNull();
      assertThat(nextCalled.get()).isTrue();
    } else {
      assertThat(nextCalled.get()).isFalse();
      assertThat(closedStatus.get()).isNotNull();
      assertThat(closedStatus.get().getCode()).isEqualTo(expectedCode);
      if (expectedDescription != null) {
        assertThat(closedStatus.get().getDescription()).isEqualTo(expectedDescription);
      }
    }
  }
}
