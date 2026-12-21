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


import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.common.base.Preconditions.checkState;

import com.google.auto.value.AutoValue;
import com.google.common.base.MoreObjects;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.Message;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ClientInterceptors;
import io.grpc.InternalServerInterceptors;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.MetricRecorder;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.xds.client.Bootstrapper.BootstrapInfo;
import io.grpc.xds.client.Bootstrapper.ServerInfo;
import java.io.Closeable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Function;
import javax.annotation.Nullable;

/**
 * Defines the parsing functionality of an HTTP filter.
 *
 * <p>A Filter may optionally implement either {@link Filter#buildClientInterceptor} or
 * {@link Filter#buildServerInterceptor} or both, and return true from corresponding
 * {@link Provider#isClientFilter()}, {@link Provider#isServerFilter()} to indicate that the filter
 * is capable of working on the client side or server side or both, respectively.
 */
interface Filter extends Closeable {

  /** Represents an opaque data structure holding configuration for a filter. */
  interface FilterConfig {
    String typeUrl();
  }

  /**
   * Looks up the most specific per-filter override config for {@code name}, with precedence
   * {@code weight} &gt; {@code route} &gt; {@code vhost}.
   */
  @Nullable
  static FilterConfig lookupOverride(
      String name,
      @Nullable VirtualHost vhost,
      @Nullable VirtualHost.Route route,
      @Nullable VirtualHost.Route.RouteAction.ClusterWeight weight) {
    FilterConfig override = weight != null ? weight.filterConfigOverrides().get(name) : null;
    if (override == null && route != null) {
      override = route.filterConfigOverrides().get(name);
    }
    return override != null || vhost == null ? override : vhost.filterConfigOverrides().get(name);
  }

  /**
   * Returns {@code true} if {@code overrideConfig} is non-null and its registered {@link Provider}
   * matches that of {@code topConfig}.
   */
  static boolean isCompatibleOverride(
      FilterConfig topConfig, @Nullable FilterConfig overrideConfig, FilterRegistry registry) {
    if (overrideConfig == null
        || topConfig.typeUrl() == null
        || overrideConfig.typeUrl() == null) {
      return false;
    }
    Filter.Provider topProvider = registry.get(topConfig.typeUrl());
    return topProvider != null && topProvider == registry.get(overrideConfig.typeUrl());
  }

  /** Result of staging filter instances prior to swapping active configuration. */
  final class StagedFilters {
    final Map<String, Filter> next;
    final List<Filter> newlyCreated;
    final List<Filter> toClose;

    StagedFilters(Map<String, Filter> next, List<Filter> newlyCreated, List<Filter> toClose) {
      this.next = next;
      this.newlyCreated = newlyCreated;
      this.toClose = toClose;
    }
  }

  /**
   * Stages the next active filter map without mutating {@code current}, reusing existing instances
   * by {@link NamedFilterConfig#filterStateKey()}, instantiating missing ones (rolling back any
   * newly created instances if instantiation fails), and collecting removed instances to close
   * post-swap.
   */
  static StagedFilters stageFilters(
      Map<String, Filter> current,
      @Nullable List<NamedFilterConfig> desired,
      FilterRegistry registry,
      Function<NamedFilterConfig, FilterContext> ctxFactory) {
    Map<String, Filter> next = new HashMap<>();
    List<Filter> newlyCreated = new ArrayList<>();
    try {
      if (desired != null) {
        for (NamedFilterConfig cfg : desired) {
          String key = cfg.filterStateKey();
          if (next.containsKey(key)) {
            continue;
          }
          Filter existing = current.get(key);
          if (existing != null) {
            next.put(key, existing);
          } else {
            String typeUrl = cfg.filterConfig.typeUrl();
            Filter.Provider provider = checkNotNull(registry.get(typeUrl), "provider %s", typeUrl);
            Filter created = checkNotNull(
                provider.newInstance(ctxFactory.apply(cfg)), "filter %s", key);
            newlyCreated.add(created);
            next.put(key, created);
          }
        }
      }
    } catch (Throwable t) {
      closeAllAddingSuppressed(newlyCreated, t);
      throw t;
    }
    List<Filter> toClose = new ArrayList<>();
    for (Map.Entry<String, Filter> entry : current.entrySet()) {
      if (!next.containsKey(entry.getKey())) {
        toClose.add(entry.getValue());
      }
    }
    return new StagedFilters(next, newlyCreated, toClose);
  }

  /**
   * Closes every filter in {@code filters} without short-circuiting if one throws, attaching any
   * subsequent exceptions as suppressed on the first and rethrowing it.
   */
  static void closeAll(Collection<Filter> filters) {
    Throwable first = null;
    for (Filter filter : filters) {
      try {
        filter.close();
      } catch (Throwable t) {
        if (first == null) {
          first = t;
        } else if (first != t) {
          first.addSuppressed(t);
        }
      }
    }
    if (first != null) {
      Throwables.throwIfUnchecked(first);
      throw new AssertionError(first);
    }
  }

  /**
   * Closes every filter in {@code filters} during rollback, attaching any exceptions as suppressed
   * on {@code primary} so rollback failures never mask the primary exception.
   */
  static void closeAllAddingSuppressed(Collection<Filter> filters, Throwable primary) {
    for (Filter filter : filters) {
      try {
        filter.close();
      } catch (Throwable t) {
        if (primary != t) {
          primary.addSuppressed(t);
        }
      }
    }
  }

  /**
   * Common interface for filter providers.
   */
  interface Provider {
    /**
     * The proto message types supported by this filter. A filter will be registered by each of its
     * supported message types.
     */
    String[] typeUrls();

    /**
     * Whether the filter can be installed on the client side.
     *
     * <p>Returns true if the filter implements {@link Filter#buildClientInterceptor}.
     */
    default boolean isClientFilter() {
      return false;
    }

    /**
     * Whether the filter can be installed into xDS-enabled servers.
     *
     * <p>Returns true if the filter implements {@link Filter#buildServerInterceptor}.
     */
    default boolean isServerFilter() {
      return false;
    }

    /**
     * Creates a new instance of the filter.
     *
     * <p>Returns a filter instance registered with the same typeUrls as the provider,
     * capable of working with the same FilterConfig type returned by provider's parse functions.
     *
     * <p>For xDS gRPC clients, new filter instances are created per combination of:
     * <ol>
     *   <li><code>XdsNameResolver</code> instance,</li>
     *   <li>Filter name+typeUrl in HttpConnectionManager (HCM) http_filters.</li>
     * </ol>
     *
     * <p>For xDS-enabled gRPC servers, new filter instances are created per combination of:
     * <ol>
     *   <li>Server instance,</li>
     *   <li>FilterChain name,</li>
     *   <li>Filter name+typeUrl in FilterChain's HCM.http_filters.</li>
     * </ol>
     */
    Filter newInstance(FilterContext context);

    /**
     * Parses the top-level filter config from raw proto message. The message may be either a {@link
     * com.google.protobuf.Any} or a {@link com.google.protobuf.Struct}.
     */
    ConfigOrError<? extends FilterConfig> parseFilterConfig(
        Message rawProtoMessage, FilterConfigParseContext context);

    /**
     * Parses the per-filter override filter config from raw proto message. The message may be
     * either a {@link com.google.protobuf.Any} or a {@link com.google.protobuf.Struct}.
     */
    ConfigOrError<? extends FilterConfig> parseFilterConfigOverride(
        Message rawProtoMessage, FilterConfigParseContext context);
  }

  ClientInterceptor NOOP_CLIENT_INTERCEPTOR = new ClientInterceptor() {
    @Override
    public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
        MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
      return next.newCall(method, callOptions);
    }
  };

  ServerInterceptor NOOP_SERVER_INTERCEPTOR = new ServerInterceptor() {
    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
        ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
      return next.startCall(call, headers);
    }
  };

  /**
   * Combines client interceptors into a single interceptor executing them in list order.
   */
  static ClientInterceptor combineClientInterceptors(List<ClientInterceptor> interceptors) {
    if (interceptors.isEmpty()) {
      return NOOP_CLIENT_INTERCEPTOR;
    }
    if (interceptors.size() == 1) {
      return interceptors.get(0);
    }
    final ImmutableList<ClientInterceptor> chain = ImmutableList.copyOf(interceptors);
    return new ClientInterceptor() {
      @Override
      public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
          MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
        return ClientInterceptors.interceptForward(next, chain).newCall(method, callOptions);
      }
    };
  }

  /**
   * Combines server interceptors into a single interceptor executing them in list order.
   */
  static ServerInterceptor combineServerInterceptors(List<ServerInterceptor> interceptors) {
    if (interceptors.isEmpty()) {
      return NOOP_SERVER_INTERCEPTOR;
    }
    if (interceptors.size() == 1) {
      return interceptors.get(0);
    }
    final ImmutableList<ServerInterceptor> chain = ImmutableList.copyOf(interceptors);
    return new ServerInterceptor() {
      @Override
      public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
          ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
        for (int i = chain.size() - 1; i >= 0; i--) {
          next = InternalServerInterceptors.interceptCallHandlerCreate(chain.get(i), next);
        }
        return next.startCall(call, headers);
      }
    };
  }

  /**
   * Per-build context passed to {@link Filter#buildClientInterceptor}. Invalidated immediately
   * after the build call returns; filters must not retain a reference to it.
   */
  final class ClientBuildContext {
    private final ScheduledExecutorService scheduler;
    private Map<String, Filter> activeFilters;
    private boolean requiresRequestPayload;
    private boolean requiresResponsePayload;
    private boolean invalidated;

    ClientBuildContext(ScheduledExecutorService scheduler, Map<String, Filter> activeFilters) {
      this.scheduler = checkNotNull(scheduler, "scheduler");
      this.activeFilters = checkNotNull(activeFilters, "activeFilters");
    }

    static ClientBuildContext forTesting(ScheduledExecutorService scheduler) {
      return new ClientBuildContext(scheduler, Collections.emptyMap());
    }

    ScheduledExecutorService scheduler() {
      checkOpen();
      return scheduler;
    }

    void requireRequestPayloadAccess() {
      checkOpen();
      requiresRequestPayload = true;
    }

    void requireResponsePayloadAccess() {
      checkOpen();
      requiresResponsePayload = true;
    }

    boolean requiresRequestPayloadAccess() {
      return requiresRequestPayload;
    }

    boolean requiresResponsePayloadAccess() {
      return requiresResponsePayload;
    }

    @Nullable
    ClientInterceptor buildNestedInterceptor(NamedFilterConfig nested) {
      checkOpen();
      checkNotNull(nested, "nested");
      String key = nested.filterStateKey();
      Filter filter = checkNotNull(activeFilters.get(key), "No active filter for %s", key);
      ClientBuildContext childCtx = new ClientBuildContext(scheduler, activeFilters);
      try {
        ClientInterceptor interceptor =
            filter.buildClientInterceptor(nested.filterConfig, null, childCtx);
        if (interceptor != null) {
          this.requiresRequestPayload |= childCtx.requiresRequestPayload;
          this.requiresResponsePayload |= childCtx.requiresResponsePayload;
        }
        return interceptor;
      } finally {
        childCtx.invalidate();
      }
    }

    @Nullable
    ClientInterceptor buildNestedInterceptorChain(List<NamedFilterConfig> nested) {
      checkOpen();
      checkNotNull(nested, "nested");
      List<ClientInterceptor> interceptors = new ArrayList<>(nested.size());
      for (NamedFilterConfig cfg : nested) {
        ClientInterceptor interceptor = buildNestedInterceptor(cfg);
        if (interceptor != null) {
          interceptors.add(interceptor);
        }
      }
      return interceptors.isEmpty() ? null : combineClientInterceptors(interceptors);
    }

    void invalidate() {
      invalidated = true;
      activeFilters = null;
    }

    private void checkOpen() {
      checkState(!invalidated, "ClientBuildContext has been invalidated");
    }
  }

  /**
   * Per-build context passed to {@link Filter#buildServerInterceptor}. Invalidated immediately
   * after the build call returns; filters must not retain a reference to it.
   */
  final class ServerBuildContext {
    private Map<String, Filter> activeFilters;
    private boolean invalidated;

    ServerBuildContext(Map<String, Filter> activeFilters) {
      this.activeFilters = checkNotNull(activeFilters, "activeFilters");
    }

    static ServerBuildContext empty() {
      return new ServerBuildContext(Collections.emptyMap());
    }

    @Nullable
    ServerInterceptor buildNestedInterceptor(NamedFilterConfig nested) {
      checkOpen();
      checkNotNull(nested, "nested");
      String key = nested.filterStateKey();
      Filter filter = checkNotNull(activeFilters.get(key), "No active filter for %s", key);
      ServerBuildContext childCtx = new ServerBuildContext(activeFilters);
      try {
        return filter.buildServerInterceptor(nested.filterConfig, null, childCtx);
      } finally {
        childCtx.invalidate();
      }
    }

    @Nullable
    ServerInterceptor buildNestedInterceptorChain(List<NamedFilterConfig> nested) {
      checkOpen();
      checkNotNull(nested, "nested");
      List<ServerInterceptor> interceptors = new ArrayList<>(nested.size());
      for (NamedFilterConfig cfg : nested) {
        ServerInterceptor interceptor = buildNestedInterceptor(cfg);
        if (interceptor != null) {
          interceptors.add(interceptor);
        }
      }
      return interceptors.isEmpty() ? null : combineServerInterceptors(interceptors);
    }

    void invalidate() {
      invalidated = true;
      activeFilters = null;
    }

    private void checkOpen() {
      checkState(!invalidated, "ServerBuildContext has been invalidated");
    }
  }

  /** Uses the FilterConfigs produced above to produce an HTTP filter interceptor for clients. */
  @Nullable
  default ClientInterceptor buildClientInterceptor(
      FilterConfig config, @Nullable FilterConfig overrideConfig, ClientBuildContext context) {
    return null;
  }

  /** Uses the FilterConfigs produced above to produce an HTTP filter interceptor for the server. */
  @Nullable
  default ServerInterceptor buildServerInterceptor(
      FilterConfig config, @Nullable FilterConfig overrideConfig, ServerBuildContext context) {
    return null;
  }

  /**
   * Releases filter resources like shared resources and remote connections.
   *
   * <p>See {@link Provider#newInstance()} for details on filter instance creation.
   */
  @Override
  default void close() {}

  /** Context carrying dynamic metadata for a filter. */
  @AutoValue
  abstract static class FilterConfigParseContext {
    abstract BootstrapInfo bootstrapInfo();

    abstract ServerInfo serverInfo();

    static Builder builder() {
      return new AutoValue_Filter_FilterConfigParseContext.Builder();
    }

    @AutoValue.Builder
    abstract static class Builder {
      abstract Builder bootstrapInfo(BootstrapInfo info);

      abstract Builder serverInfo(ServerInfo info);

      abstract FilterConfigParseContext build();
    }
  }

  /** Context containing naming and metrics reporting objects for a filter instance. */
  @AutoValue
  abstract static class FilterContext {
    abstract String filterName();

    abstract MetricRecorder metricsRecorder();

    static FilterContext create(String filterName, MetricRecorder metricsRecorder) {
      return new AutoValue_Filter_FilterContext(filterName, metricsRecorder);
    }
  }

  /** Filter config with instance name. */
  final class NamedFilterConfig {
    // filter instance name
    final String name;
    final FilterConfig filterConfig;

    NamedFilterConfig(String name, FilterConfig filterConfig) {
      this.name = name;
      this.filterConfig = filterConfig;
    }

    String filterStateKey() {
      return name + "_" + filterConfig.typeUrl();
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      NamedFilterConfig that = (NamedFilterConfig) o;
      return Objects.equals(name, that.name)
          && Objects.equals(filterConfig, that.filterConfig);
    }

    @Override
    public int hashCode() {
      return Objects.hash(name, filterConfig);
    }

    @Override
    public String toString() {
      return MoreObjects.toStringHelper(this)
          .add("name", name)
          .add("filterConfig", filterConfig)
          .toString();
    }
  }
}
