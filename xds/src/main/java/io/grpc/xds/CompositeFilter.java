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

import com.github.xds.core.v3.TypedExtensionConfig;
import com.github.xds.type.matcher.v3.Matcher;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.MoreObjects;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.re2j.PatternSyntaxException;
import io.envoyproxy.envoy.extensions.common.matching.v3.ExtensionWithMatcher;
import io.envoyproxy.envoy.extensions.common.matching.v3.ExtensionWithMatcherPerRoute;
import io.envoyproxy.envoy.extensions.filters.common.matcher.action.v3.SkipFilter;
import io.envoyproxy.envoy.extensions.filters.http.composite.v3.ExecuteFilterAction;
import io.envoyproxy.envoy.type.v3.FractionalPercent;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusOr;
import io.grpc.internal.GrpcUtil;
import io.grpc.xds.internal.matcher.MatchContext;
import io.grpc.xds.internal.matcher.MatchResult;
import io.grpc.xds.internal.matcher.UnifiedMatcher;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.Logger;
import javax.annotation.Nullable;

/**
 * The composite filter of gRFC A103: a matcher tree that selects which nested filters to run for
 * each RPC.
 *
 * <p>Stateless singleton. Nested filter instances are owned by the resolver or server keyed by
 * {@link NamedFilterConfig#filterStateKey()} and accessed via {@link ClientBuildContext} /
 * {@link ServerBuildContext} during interceptor construction.
 */
final class CompositeFilter implements Filter {

  static final CompositeFilter INSTANCE = new CompositeFilter();
  static final String TYPE_URL_EXTENSION_WITH_MATCHER =
      "type.googleapis.com/envoy.extensions.common.matching.v3.ExtensionWithMatcher";
  static final String TYPE_URL_EXTENSION_WITH_MATCHER_PER_ROUTE =
      "type.googleapis.com/envoy.extensions.common.matching.v3.ExtensionWithMatcherPerRoute";
  private static final String TYPE_URL_COMPOSITE =
      "type.googleapis.com/envoy.extensions.filters.http.composite.v3.Composite";
  private static final Logger logger = Logger.getLogger(CompositeFilter.class.getName());

  private CompositeFilter() {}

  static final class Provider implements Filter.Provider {

    @Override
    public String[] typeUrls() {
      return new String[] {
          TYPE_URL_EXTENSION_WITH_MATCHER,
          TYPE_URL_EXTENSION_WITH_MATCHER_PER_ROUTE
      };
    }

    @Override
    public boolean isClientFilter() {
      return isSupported();
    }

    @Override
    public boolean isServerFilter() {
      return isSupported();
    }

    @Override
    public Filter newInstance(FilterContext context) {
      return INSTANCE;
    }

    @Override
    public ConfigOrError<CompositeFilterConfig> parseFilterConfig(
        Message rawProtoMessage, FilterConfigParseContext context) {
      ConfigOrError<ExtensionWithMatcher> unpacked =
          unpackConfigProto(rawProtoMessage, context, ExtensionWithMatcher.class);
      if (unpacked.errorDetail != null) {
        return ConfigOrError.fromError(unpacked.errorDetail);
      }
      ExtensionWithMatcher proto = unpacked.config;
      if (!proto.hasExtensionConfig() || !proto.getExtensionConfig().hasTypedConfig()) {
        return ConfigOrError.fromError(
            "ExtensionWithMatcher.extension_config must contain an empty Composite proto");
      }
      Filter.UnpackedFilterConfig extensionConfig;
      try {
        extensionConfig = Filter.unpackTypedStruct(proto.getExtensionConfig().getTypedConfig());
      } catch (InvalidProtocolBufferException e) {
        return ConfigOrError.fromError(
            "Invalid ExtensionWithMatcher.extension_config proto: " + e);
      }
      if (!TYPE_URL_COMPOSITE.equals(extensionConfig.typeUrl)) {
        return ConfigOrError.fromError(
            "ExtensionWithMatcher.extension_config must contain an empty Composite proto");
      }
      // A missing xds_matcher is permitted here and makes the filter a no-op passthrough; a
      // per-route override may still supply one. The deprecated `matcher` field is ignored.
      return parseMatcherConfig(proto.hasXdsMatcher() ? proto.getXdsMatcher() : null, context);
    }

    @Override
    public ConfigOrError<CompositeFilterConfig> parseFilterConfigOverride(
        Message rawProtoMessage, FilterConfigParseContext context) {
      ConfigOrError<ExtensionWithMatcherPerRoute> unpacked =
          unpackConfigProto(rawProtoMessage, context, ExtensionWithMatcherPerRoute.class);
      if (unpacked.errorDetail != null) {
        return ConfigOrError.fromError(unpacked.errorDetail);
      }
      if (!unpacked.config.hasXdsMatcher()) {
        return ConfigOrError.fromError("ExtensionWithMatcherPerRoute.xds_matcher must be set");
      }
      return parseMatcherConfig(unpacked.config.getXdsMatcher(), context);
    }

    private static <T extends Message> ConfigOrError<T> unpackConfigProto(
        Message rawProtoMessage, FilterConfigParseContext context, Class<T> clazz) {
      if (!(rawProtoMessage instanceof Any)) {
        return ConfigOrError.fromError(
            "Invalid message type: " + rawProtoMessage.getClass().getName());
      }
      if (context.recursionDepth() >= FilterConfigParseContext.MAX_RECURSION_DEPTH) {
        return ConfigOrError.fromError("Maximum recursion depth of "
            + FilterConfigParseContext.MAX_RECURSION_DEPTH + " exceeded");
      }
      Any any = (Any) rawProtoMessage;
      if (!any.is(clazz)) {
        return ConfigOrError.fromError(
            "Expected " + clazz.getSimpleName() + " but got: " + any.getTypeUrl());
      }
      try {
        return ConfigOrError.fromConfig(any.unpack(clazz));
      } catch (InvalidProtocolBufferException e) {
        return ConfigOrError.fromError("Invalid proto: " + e);
      }
    }

    private static ConfigOrError<CompositeFilterConfig> parseMatcherConfig(
        @Nullable Matcher matcherProto, FilterConfigParseContext context) {
      if (matcherProto == null) {
        return ConfigOrError.fromConfig(
            new CompositeFilterConfig(/* matcher= */ null, /* matcherProto= */ null));
      }
      try {
        UnifiedMatcher<FilterDelegate> matcher = UnifiedMatcher.fromProto(
            matcherProto,
            /* allowKeepMatching= */ false,
            /* allowEmptyMatcher= */ false,
            action -> createFilterDelegate(action, context));
        return ConfigOrError.fromConfig(new CompositeFilterConfig(matcher, matcherProto));
      } catch (IllegalArgumentException | PatternSyntaxException e) {
        String detail = e.getMessage() != null ? e.getMessage() : e.toString();
        return ConfigOrError.fromError("Failed to create matcher: " + detail);
      }
    }

    private static boolean isSupported() {
      return GrpcUtil.getFlag("GRPC_EXPERIMENTAL_XDS_COMPOSITE_FILTER", false);
    }

    private static FilterDelegate createFilterDelegate(
        TypedExtensionConfig config, FilterConfigParseContext context) {
      Any actionAny = config.getTypedConfig();
      if (actionAny.is(SkipFilter.class)) {
        try {
          SkipFilter unused = actionAny.unpack(SkipFilter.class);
        } catch (InvalidProtocolBufferException e) {
          throw new IllegalArgumentException("Could not parse SkipFilter action", e);
        }
        return FilterDelegate.SKIP;
      }
      if (!actionAny.is(ExecuteFilterAction.class)) {
        throw new IllegalArgumentException(
            "Expected ExecuteFilterAction or SkipFilter but got: " + actionAny.getTypeUrl());
      }
      ExecuteFilterAction executeAction;
      try {
        executeAction = actionAny.unpack(ExecuteFilterAction.class);
      } catch (InvalidProtocolBufferException e) {
        throw new IllegalArgumentException("Could not parse ExecuteFilterAction", e);
      }
      FractionalPercent samplePercent = null;
      if (executeAction.hasSamplePercent()) {
        if (!executeAction.getSamplePercent().hasDefaultValue()) {
          throw new IllegalArgumentException(
              "ExecuteFilterAction.sample_percent.default_value: field not set");
        }
        samplePercent = executeAction.getSamplePercent().getDefaultValue();
      }
      List<io.envoyproxy.envoy.config.core.v3.TypedExtensionConfig> childConfigs;
      if (executeAction.hasFilterChain()) {
        childConfigs = executeAction.getFilterChain().getTypedConfigList();
      } else if (executeAction.hasTypedConfig()) {
        childConfigs = Collections.singletonList(executeAction.getTypedConfig());
      } else {
        throw new IllegalArgumentException(
            "ExecuteFilterAction must specify either typed_config or filter_chain");
      }
      FilterConfigParseContext childContext =
          context.toBuilder().recursionDepth(context.recursionDepth() + 1).build();
      List<NamedFilterConfig> configs = new ArrayList<>(childConfigs.size());
      Status clientUnsupportedError = null;
      Status serverUnsupportedError = null;
      for (io.envoyproxy.envoy.config.core.v3.TypedExtensionConfig childFilterConfig
          : childConfigs) {
        if (!childFilterConfig.hasTypedConfig()) {
          throw new IllegalArgumentException(
              "Nested filter [" + childFilterConfig.getName() + "] has no typed_config");
        }
        Filter.UnpackedFilterConfig unpacked;
        try {
          unpacked = Filter.unpackTypedStruct(childFilterConfig.getTypedConfig());
        } catch (InvalidProtocolBufferException e) {
          throw new IllegalArgumentException("Failed to unpack TypedStruct", e);
        }
        String typeUrl = unpacked.typeUrl;
        Filter.Provider provider = context.filterRegistry().get(typeUrl);
        if (provider == null || (!provider.isClientFilter() && !provider.isServerFilter())) {
          throw new IllegalArgumentException("Action filter not found: " + typeUrl);
        }

        String childName = childFilterConfig.getName();
        String label = childName.isEmpty() ? typeUrl : childName;
        ConfigOrError<? extends FilterConfig> parsed =
            provider.parseFilterConfig(unpacked.rawConfig, childContext);
        if (parsed.errorDetail != null) {
          throw new IllegalArgumentException(
              "Failed to parse child filter [" + label + "]: " + parsed.errorDetail);
        }
        if (XdsListenerResource.isTerminalFilter(parsed.config)) {
          throw new IllegalArgumentException(
              "Nested filter cannot be a terminal filter: " + typeUrl);
        }
        if (clientUnsupportedError == null && !provider.isClientFilter()) {
          clientUnsupportedError = Status.UNAVAILABLE.withDescription(
              "Filter " + label + " is not supported on client side");
        }
        if (serverUnsupportedError == null && !provider.isServerFilter()) {
          serverUnsupportedError = Status.UNAVAILABLE.withDescription(
              "Filter " + label + " is not supported on server side");
        }
        configs.add(new NamedFilterConfig(childName, parsed.config));
      }
      return new FilterDelegate(
          configs, clientUnsupportedError, serverUnsupportedError, samplePercent);
    }
  }

  static final class CompositeFilterConfig implements FilterConfig {
    @Nullable
    final UnifiedMatcher<FilterDelegate> matcher;
    @Nullable
    private final Matcher matcherProto;

    CompositeFilterConfig(
        @Nullable UnifiedMatcher<FilterDelegate> matcher, @Nullable Matcher matcherProto) {
      Preconditions.checkArgument(
          (matcher == null) == (matcherProto == null),
          "matcher and matcherProto must both be null or both non-null");
      this.matcher = matcher;
      this.matcherProto = matcherProto;
    }

    @Override
    public String typeUrl() {
      return TYPE_URL_EXTENSION_WITH_MATCHER;
    }

    @Override
    public List<NamedFilterConfig> directNestedFilterConfigs(boolean isServer) {
      if (matcher == null) {
        return Collections.emptyList();
      }
      List<NamedFilterConfig> nested = new ArrayList<>();
      matcher.forEachAction(delegate -> {
        if (delegate == FilterDelegate.SKIP || delegate.unsupportedError(isServer) != null) {
          return;
        }
        nested.addAll(delegate.configs);
      });
      return Collections.unmodifiableList(nested);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof CompositeFilterConfig)) {
        return false;
      }
      return Objects.equals(matcherProto, ((CompositeFilterConfig) o).matcherProto);
    }

    @Override
    public int hashCode() {
      return Objects.hashCode(matcherProto);
    }

    @Override
    public String toString() {
      return "CompositeFilterConfig{matcher=" + (matcher == null ? "none" : "set") + "}";
    }
  }

  static final class FilterDelegate {
    static final FilterDelegate SKIP =
        new FilterDelegate(Collections.emptyList(), null, null, null);

    final ImmutableList<NamedFilterConfig> configs;
    @Nullable
    final Status clientUnsupportedError;
    @Nullable
    final Status serverUnsupportedError;
    private final int ratePerMillion;
    private final ThreadSafeRandom random;

    FilterDelegate(
        List<NamedFilterConfig> configs,
        @Nullable Status clientUnsupportedError,
        @Nullable Status serverUnsupportedError,
        @Nullable FractionalPercent samplePercent) {
      this(configs, clientUnsupportedError, serverUnsupportedError, samplePercent,
          ThreadSafeRandom.ThreadSafeRandomImpl.instance);
    }

    @VisibleForTesting
    FilterDelegate(
        List<NamedFilterConfig> configs,
        @Nullable Status clientUnsupportedError,
        @Nullable Status serverUnsupportedError,
        @Nullable FractionalPercent samplePercent,
        ThreadSafeRandom random) {
      this.configs = ImmutableList.copyOf(configs);
      this.clientUnsupportedError = clientUnsupportedError;
      this.serverUnsupportedError = serverUnsupportedError;
      this.ratePerMillion = calculateRatePerMillion(samplePercent);
      this.random = random;
    }

    @Nullable
    Status unsupportedError(boolean isServer) {
      return isServer ? serverUnsupportedError : clientUnsupportedError;
    }

    private static int calculateRatePerMillion(@Nullable FractionalPercent samplePercent) {
      if (samplePercent == null) {
        return 1_000_000;
      }
      long numerator = Integer.toUnsignedLong(samplePercent.getNumerator());
      long rate;
      switch (samplePercent.getDenominator()) {
        case HUNDRED:
          rate = numerator * 10_000L;
          break;
        case TEN_THOUSAND:
          rate = numerator * 100L;
          break;
        case MILLION:
          rate = numerator;
          break;
        case UNRECOGNIZED:
        default:
          throw new IllegalArgumentException(
              "Unknown denominator type: " + samplePercent.getDenominator());
      }
      return (int) Math.min(rate, 1_000_000L);
    }

    boolean shouldExecute() {
      if (ratePerMillion >= 1_000_000) {
        return true;
      }
      if (ratePerMillion <= 0) {
        return false;
      }
      return random.nextInt(1_000_000) < ratePerMillion;
    }
  }

  private static CompositeFilterConfig effectiveConfig(
      FilterConfig config, @Nullable FilterConfig overrideConfig) {
    return overrideConfig instanceof CompositeFilterConfig
        ? (CompositeFilterConfig) overrideConfig : (CompositeFilterConfig) config;
  }

  @Override
  @Nullable
  public ClientInterceptor buildClientInterceptor(
      FilterConfig config, @Nullable FilterConfig overrideConfig, ClientBuildContext context) {
    Preconditions.checkNotNull(config, "config");
    Preconditions.checkNotNull(context, "context");
    CompositeFilterConfig effective = effectiveConfig(config, overrideConfig);
    if (effective.matcher == null) {
      return null;
    }

    final Map<FilterDelegate, StatusOr<ClientInterceptor>> resolvedInterceptors =
        buildResolvedInterceptors(
            effective, /* isServer= */ false, context::buildNestedInterceptorChain);

    return new ClientInterceptor() {
      @Override
      public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
          MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
        return new CompositeClientCall<>(
            method, callOptions, next, effective.matcher, resolvedInterceptors);
      }
    };
  }

  @Override
  @Nullable
  public ServerInterceptor buildServerInterceptor(
      FilterConfig config, @Nullable FilterConfig overrideConfig, ServerBuildContext context) {
    Preconditions.checkNotNull(config, "config");
    Preconditions.checkNotNull(context, "context");
    CompositeFilterConfig effective = effectiveConfig(config, overrideConfig);
    if (effective.matcher == null) {
      return null;
    }

    final Map<FilterDelegate, StatusOr<ServerInterceptor>> resolvedInterceptors =
        buildResolvedInterceptors(
            effective, /* isServer= */ true, context::buildNestedInterceptorChain);

    return new ServerInterceptor() {
      @Override
      public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
          ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
        StatusOr<ServerInterceptor> selected = selectInterceptor(
            effective.matcher,
            resolvedInterceptors,
            headers,
            call.getMethodDescriptor().getFullMethodName(),
            call.getAuthority());
        if (!selected.hasValue()) {
          call.close(selected.getStatus(), new Metadata());
          return new ServerCall.Listener<ReqT>() {};
        }
        ServerInterceptor interceptor = selected.getValue();
        return interceptor == null
            ? next.startCall(call, headers)
            : interceptor.interceptCall(call, headers, next);
      }
    };
  }

  private static <I> Map<FilterDelegate, StatusOr<I>> buildResolvedInterceptors(
      CompositeFilterConfig effective,
      boolean isServer,
      Function<List<NamedFilterConfig>, I> buildChain) {
    // Keyed by FilterDelegate instance identity.
    IdentityHashMap<FilterDelegate, StatusOr<I>> resolved = new IdentityHashMap<>();
    effective.matcher.forEachAction(delegate -> {
      if (delegate == FilterDelegate.SKIP || resolved.containsKey(delegate)) {
        return;
      }
      Status unsupportedError = delegate.unsupportedError(isServer);
      if (unsupportedError != null) {
        resolved.put(delegate, StatusOr.fromStatus(unsupportedError));
        return;
      }
      resolved.put(delegate, StatusOr.fromValue(buildChain.apply(delegate.configs)));
    });
    return Collections.unmodifiableMap(resolved);
  }

  private static <I> StatusOr<I> selectInterceptor(
      UnifiedMatcher<FilterDelegate> matcher,
      Map<FilterDelegate, StatusOr<I>> interceptorsMap,
      Metadata headers,
      String fullMethodName,
      @Nullable String host) {
    MatchContext context = MatchContext.newBuilder()
        .setMetadata(headers)
        .setMethod("POST")
        .setPath("/" + fullMethodName)
        .setHost(host)
        .build();

    MatchResult<FilterDelegate> matchResult;
    try {
      matchResult = matcher.match(context);
    } catch (RuntimeException e) {
      logger.log(Level.FINE, "Composite filter matcher evaluation failed for " + fullMethodName, e);
      return StatusOr.fromStatus(Status.UNAVAILABLE
          .withDescription("composite filter matcher evaluation failed")
          .withCause(e));
    }
    if (!matchResult.matched) {
      logger.log(Level.FINE, "No match in composite filter matcher tree for {0}", fullMethodName);
      return StatusOr.fromStatus(
          Status.UNAVAILABLE.withDescription("no match found in composite filter"));
    }
    if (matchResult.actions.size() != 1) {
      return StatusOr.fromStatus(Status.INTERNAL.withDescription(
          "composite filter: matcher succeeded but did not return actions"));
    }
    FilterDelegate delegate = matchResult.actions.get(0);
    if (delegate == FilterDelegate.SKIP) {
      return StatusOr.fromValue(null);
    }
    if (!delegate.shouldExecute()) {
      logger.log(Level.FINE, "Matched action not sampled, skipping nested filters for {0}",
          fullMethodName);
      return StatusOr.fromValue(null);
    }
    StatusOr<I> interceptor = interceptorsMap.get(delegate);
    if (interceptor == null) {
      return StatusOr.fromStatus(Status.INTERNAL.withDescription(
          "no filter chain found for matched composite filter action"));
    }
    return interceptor;
  }

  /**
   * Relies on the {@link ClientCall} contract: calls are not thread-safe except {@code request()}
   * and {@code cancel()}, and {@code start()} completes before other stream methods are invoked.
   * The delegate is published before it is started, so re-entrant calls from the listener inside
   * {@code start()} already reach it. Tiny state transitions are guarded by {@code this}; the
   * monitor is never held across matcher evaluation, delegate creation/start/cancel, or listener
   * callbacks.
   */
  private static final class CompositeClientCall<ReqT, RespT>
      extends ForwardingClientCall<ReqT, RespT> {
    private final MethodDescriptor<ReqT, RespT> method;
    private final CallOptions callOptions;
    private final Channel next;
    private final UnifiedMatcher<FilterDelegate> matcher;
    private final Map<FilterDelegate, StatusOr<ClientInterceptor>> interceptorsMap;
    // Null until start() publishes a delegate. Volatile so steady-state delegate() is lock-free.
    private volatile ClientCall<ReqT, RespT> delegate;
    // Guarded by this.
    private boolean started;
    private boolean delegateStarted;
    private boolean cancelled;
    @Nullable
    private String cancelMessage;
    @Nullable
    private Throwable cancelCause;

    CompositeClientCall(MethodDescriptor<ReqT, RespT> method, CallOptions callOptions,
        Channel next, UnifiedMatcher<FilterDelegate> matcher,
        Map<FilterDelegate, StatusOr<ClientInterceptor>> interceptorsMap) {
      this.method = method;
      this.callOptions = callOptions;
      this.next = next;
      this.matcher = matcher;
      this.interceptorsMap = interceptorsMap;
    }

    private static final ClientCall<Object, Object> NOOP_CALL =
        new ClientCall<Object, Object>() {
          @Override
          public void start(Listener<Object> responseListener, Metadata headers) {}

          @Override
          public void request(int numMessages) {}

          @Override
          public void cancel(@Nullable String message, @Nullable Throwable cause) {}

          @Override
          public void halfClose() {}

          @Override
          public void sendMessage(Object message) {}

          @Override
          public boolean isReady() {
            return false;
          }
        };

    @SuppressWarnings("unchecked")
    private static <ReqT, RespT> ClientCall<ReqT, RespT> noopCall() {
      return (ClientCall<ReqT, RespT>) NOOP_CALL;
    }

    @Override
    protected ClientCall<ReqT, RespT> delegate() {
      ClientCall<ReqT, RespT> call = delegate;
      Preconditions.checkState(call != null, "Not started");
      return call;
    }

    @Override
    public void cancel(@Nullable String message, @Nullable Throwable cause) {
      ClientCall<ReqT, RespT> callToCancel;
      synchronized (this) {
        if (!delegateStarted) {
          if (!cancelled) {
            cancelled = true;
            cancelMessage = message;
            cancelCause = cause;
          }
          return;
        }
        callToCancel = delegate;
      }
      callToCancel.cancel(message, cause);
    }

    @Override
    public void start(Listener<RespT> responseListener, Metadata headers) {
      synchronized (this) {
        Preconditions.checkState(!started, "Already started");
        Preconditions.checkState(!cancelled, "Call was cancelled");
        started = true;
      }

      // Per gRFC A106 (grpc/proposal#520 L785), client match host is the channel authority,
      // matching xDS virtual-host routing and ExternalProcessorClientInterceptor.java:698.
      StatusOr<ClientInterceptor> selected = selectInterceptor(
          matcher, interceptorsMap, headers, method.getFullMethodName(), next.authority());
      if (!selected.hasValue()) {
        failCall(responseListener, selected.getStatus());
        return;
      }

      Status cancelledStatus = null;
      synchronized (this) {
        if (cancelled) {
          delegate = noopCall();
          delegateStarted = true;
          cancelledStatus = statusFromCancel(cancelMessage, cancelCause);
        }
      }
      if (cancelledStatus != null) {
        responseListener.onClose(cancelledStatus, new Metadata());
        return;
      }

      ClientInterceptor interceptor = selected.getValue();
      ClientCall<ReqT, RespT> realCall = interceptor == null
          ? next.newCall(method, callOptions)
          : interceptor.interceptCall(method, callOptions, next);

      boolean cancelledBeforeStart = false;
      String pendingCancelMessage = null;
      Throwable pendingCancelCause = null;
      synchronized (this) {
        if (cancelled) {
          delegate = noopCall();
          delegateStarted = true;
          cancelledBeforeStart = true;
          pendingCancelMessage = cancelMessage;
          pendingCancelCause = cancelCause;
        } else {
          delegate = realCall;
        }
      }
      if (cancelledBeforeStart) {
        realCall.cancel(pendingCancelMessage, pendingCancelCause);
        responseListener.onClose(
            statusFromCancel(pendingCancelMessage, pendingCancelCause), new Metadata());
        return;
      }

      boolean startSucceeded = false;
      try {
        realCall.start(responseListener, headers);
        startSucceeded = true;
      } finally {
        boolean flushCancel = false;
        synchronized (this) {
          delegateStarted = true;
          if (startSucceeded && cancelled) {
            flushCancel = true;
            pendingCancelMessage = cancelMessage;
            pendingCancelCause = cancelCause;
          }
        }
        if (flushCancel) {
          realCall.cancel(pendingCancelMessage, pendingCancelCause);
        }
      }
    }

    private void failCall(Listener<RespT> responseListener, Status status) {
      synchronized (this) {
        delegate = noopCall();
        delegateStarted = true;
      }
      responseListener.onClose(status, new Metadata());
    }

    private static Status statusFromCancel(@Nullable String message, @Nullable Throwable cause) {
      Status status = Status.CANCELLED;
      if (message != null) {
        status = status.withDescription(message);
      }
      if (cause != null) {
        status = status.withCause(cause);
      }
      return status;
    }

    @Override
    public String toString() {
      return MoreObjects.toStringHelper(this).add("delegate", delegate).toString();
    }
  }
}
