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

package io.grpc.xds.internal.matcher;

import static com.google.common.base.Preconditions.checkNotNull;

import com.github.xds.core.v3.TypedExtensionConfig;
import com.github.xds.type.matcher.v3.Matcher;
import com.google.common.annotations.VisibleForTesting;
import java.util.function.Function;
import javax.annotation.Nullable;

/**
 * Represents a compiled xDS Matcher.
 */
public abstract class UnifiedMatcher<A> {

  static final int MAX_RECURSION_DEPTH = 16;
 
  @VisibleForTesting
  protected UnifiedMatcher() {}

  public abstract MatchResult<A> match(MatchContext context);

  static MatchInput resolveInput(TypedExtensionConfig config) {
    String typeUrl = config.getTypedConfig().getTypeUrl();
    MatchInputProvider provider = MatchInputRegistry.getDefaultRegistry().getProvider(typeUrl);
    if (provider == null) {
      throw new IllegalArgumentException("Unsupported input type: " + typeUrl);
    }
    return provider.getInput(config);
  }

  /**
   * Parses a proto Matcher into a UnifiedMatcher, transforming each leaf action with
   * {@code actionParser}.
   *
   * @param proto the proto matcher
   * @param strict if {@code true}, rejects {@code keep_matching=true} and empty matchers lacking
   *     both {@code matcher_list} and {@code matcher_tree}
   * @param actionParser parses each leaf action into {@code A} (may throw to reject unsupported
   *     actions; must not return null)
   */
  public static <A> UnifiedMatcher<A> fromProto(
      Matcher proto, boolean strict, Function<TypedExtensionConfig, A> actionParser) {
    checkNotNull(proto, "proto");
    checkNotNull(actionParser, "actionParser");
    checkRecursionDepth(proto, 0, strict);
    return fromProtoInternal(proto, actionParser);
  }

  /**
   * Parses a proto Matcher into a UnifiedMatcher, allowing all actions.
   */
  static UnifiedMatcher<TypedExtensionConfig> fromProto(Matcher proto) {
    return fromProto(proto, /* strict= */ false, Function.identity());
  }

  static <A> UnifiedMatcher<A> fromProtoInternal(
      Matcher proto, Function<TypedExtensionConfig, A> actionParser) {
    Matcher.OnMatch onNoMatch = proto.hasOnNoMatch() ? proto.getOnNoMatch() : null;
    if (proto.hasMatcherList()) {
      return new MatcherList<>(proto.getMatcherList(), onNoMatch, actionParser);
    } else if (proto.hasMatcherTree()) {
      return new MatcherTree<>(proto.getMatcherTree(), onNoMatch, actionParser);
    }
    return new NoOpMatcher<>(onNoMatch, actionParser);
  }

  private static void checkRecursionDepth(Matcher proto, int currentDepth, boolean strict) {
    if (currentDepth >= MAX_RECURSION_DEPTH) {
      throw new IllegalArgumentException(
          "Matcher tree depth exceeds limit of " + MAX_RECURSION_DEPTH);
    }
    if (proto.hasMatcherList()) {
      for (Matcher.MatcherList.FieldMatcher fm : proto.getMatcherList().getMatchersList()) {
        if (fm.hasOnMatch()) {
          checkOnMatch(fm.getOnMatch(), currentDepth + 1, strict);
        }
      }
    } else if (proto.hasMatcherTree()) {
      Matcher.MatcherTree tree = proto.getMatcherTree();
      if (tree.hasExactMatchMap()) {
        for (Matcher.OnMatch onMatch : tree.getExactMatchMap().getMapMap().values()) {
          checkOnMatch(onMatch, currentDepth + 1, strict);
        }
      } else if (tree.hasPrefixMatchMap()) {
        for (Matcher.OnMatch onMatch : tree.getPrefixMatchMap().getMapMap().values()) {
          checkOnMatch(onMatch, currentDepth + 1, strict);
        }
      }
    } else if (strict) {
      throw new IllegalArgumentException("xds_matcher: no matcher_list or matcher_tree specified");
    }
    if (proto.hasOnNoMatch()) {
      checkOnMatch(proto.getOnNoMatch(), currentDepth + 1, strict);
    }
  }

  private static void checkOnMatch(Matcher.OnMatch onMatch, int nextDepth, boolean strict) {
    if (strict && onMatch.getKeepMatching()) {
      throw new IllegalArgumentException("keep_matching is not permitted");
    }
    if (onMatch.hasMatcher()) {
      checkRecursionDepth(onMatch.getMatcher(), nextDepth, strict);
    }
  }
  
  private static final class NoOpMatcher<A> extends UnifiedMatcher<A> {
    @Nullable 
    private final OnMatch<A> onNoMatch;
    
    NoOpMatcher(@Nullable Matcher.OnMatch onNoMatchProto,
        Function<TypedExtensionConfig, A> actionParser) {
      if (onNoMatchProto != null) {
        this.onNoMatch = new OnMatch<>(onNoMatchProto, actionParser);
      } else {
        this.onNoMatch = null;
      }
    }

    @Override
    public MatchResult<A> match(MatchContext context) {
      if (onNoMatch != null) {
        return onNoMatch.evaluate(context);
      }
      return MatchResult.noMatch();
    }
  }
}
