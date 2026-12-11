package io.kestra.plugin.clay;

import java.net.ConnectException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import javax.net.ssl.SSLHandshakeException;

import io.kestra.core.http.HttpRequest;
import io.kestra.core.http.HttpResponse;
import io.kestra.core.http.client.HttpClient;
import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.HttpClientException;
import io.kestra.core.http.client.HttpClientRequestException;
import io.kestra.core.http.client.HttpClientResponseException;
import io.kestra.core.http.client.configurations.HttpConfiguration;
import io.kestra.core.http.client.configurations.TimeoutConfiguration;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Data;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.models.tasks.retrys.AbstractRetry;
import io.kestra.core.models.tasks.retrys.Exponential;
import io.kestra.core.runners.RunContext;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Push rows to a Clay table",
    description = """
        Sends records to a Clay table through its inbound webhook, in sequential batches. \
        Each chunk is retried on its own: by default, network errors, HTTP 429 and HTTP 5xx responses are \
        retried up to 3 times with exponential backoff (1s, then 2s, at most 10s). Set `options.retry` to \
        change the policy. The task no longer waits for a `Retry-After` header itself; the underlying HTTP \
        library still honors it once for a 429 or 503 before the policy's retries."""
)
@Plugin(
    examples = {
        @Example(
            title = "Send rows to a Clay table",
            full = true,
            code = """
                id: push_leads_to_clay
                namespace: company.growth

                tasks:
                  - id: push_to_clay
                    type: io.kestra.plugin.clay.PushRows
                    webhookUrl: "{{ secret('CLAY_WEBHOOK_URL') }}"
                    authToken: "{{ secret('CLAY_WEBHOOK_TOKEN') }}"
                    rows:
                      - email: alice@example.com
                        company: Acme
                      - email: bob@example.com
                        company: Globex
                    chunkSize: 100
                    failOnPartialError: true
                """
        ),
        @Example(
            title = "Send rows produced by another task",
            full = true,
            code = """
                id: push_query_results_to_clay
                namespace: company.growth

                tasks:
                  - id: query_contacts
                    type: io.kestra.plugin.jdbc.postgresql.Query
                    url: "jdbc:postgresql://localhost:5432/crm"
                    username: "{{ secret('PG_USER') }}"
                    password: "{{ secret('PG_PASSWORD') }}"
                    sql: "SELECT email, first_name, company FROM contacts WHERE enriched_at IS NULL"
                    fetchType: FETCH

                  - id: push_to_clay
                    type: io.kestra.plugin.clay.PushRows
                    webhookUrl: "{{ secret('CLAY_WEBHOOK_URL') }}"
                    rows: "{{ outputs.query_contacts.rows }}"
                    chunkSize: 100
                """
        )
    }
)
public class PushRows extends Task implements RunnableTask<PushRows.Output> {
    private static final int MAX_ROWS_PER_EXECUTION = 50_000;
    private static final int MAX_CHUNK_SIZE = 5_000;
    private static final int ERROR_BODY_EXCERPT_LENGTH = 200;
    private static final String METHOD = "POST";
    // Statuses retried by default: a 429 or any 5xx.
    private static final List<Integer> RETRIABLE_STATUS_CODES = Stream.concat(
        Stream.of(429),
        IntStream.rangeClosed(500, 599).boxed()
    ).toList();
    private static final Exponential RETRY_POLICY = Exponential.builder()
        .interval(Duration.ofSeconds(1))
        .maxInterval(Duration.ofSeconds(10))
        .delayFactor(2.0)
        .maxAttempts(3)
        .build();
    private static final TimeoutConfiguration TIMEOUT = TimeoutConfiguration.builder()
        .connectTimeout(Property.ofValue(Duration.ofSeconds(10)))
        .readIdleTimeout(Property.ofValue(Duration.ofSeconds(30)))
        .build();

    @Schema(
        title = "Clay webhook URL",
        description = """
            Absolute HTTP(S) URL generated for the Clay table webhook. Store it as a Kestra secret."""
    )
    @NotNull
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    @PluginProperty(group = "connection", secret = true)
    private Property<String> webhookUrl;

    @Schema(
        title = "Clay webhook authentication token",
        description = """
            Optional token sent as a Bearer authorization header. Store it as a Kestra secret."""
    )
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    @PluginProperty(group = "connection", secret = true)
    private Property<String> authToken;

    @Schema(
        title = Data.From.TITLE,
        description = Data.From.DESCRIPTION,
        anyOf = { String.class, List.class, Map.class }
    )
    @NotNull
    @ToString.Exclude
    @PluginProperty(dynamic = true, group = "source")
    private Object rows;

    @Schema(
        title = "Rows per HTTP request",
        description = """
            Maximum rows in each request. Must be between 1 and 5,000. Defaults to 100. \
            A single execution accepts at most 50,000 rows in total."""
    )
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<@Min(1) @Max(MAX_CHUNK_SIZE) Integer> chunkSize = Property.ofValue(100);

    @Schema(
        title = "Fail when a chunk cannot be sent",
        description = """
            When true, fail after the first chunk exhausts retries. \
            When false, record the failed chunk and continue. Defaults to true."""
    )
    @Builder.Default
    @PluginProperty(group = "reliability")
    private Property<Boolean> failOnPartialError = Property.ofValue(true);

    @Schema(
        title = "HTTP client options",
        description = """
            Optional Kestra HTTP configuration (timeouts, proxy, retry) for the webhook calls. Set `retry` to \
            change the retry policy of each chunk; it defaults to an exponential backoff of 1s, at most 10s, \
            for 3 attempts. User-set `retryOnStatusCodesByMethod`, `retryOnStatusCodes` and \
            `retryableTransportFailureMethods` are kept; unset ones default to retrying the webhook call on \
            a 429, any 5xx and any network error. `timeout` defaults to a 10s connect and a 30s read-idle \
            timeout. `allowFailed` and `allowedResponseCodes` are ignored: a non-2xx response always fails \
            the chunk."""
    )
    @PluginProperty(group = "advanced")
    private HttpConfiguration options;

    @Override
    public Output run(RunContext runContext) throws Exception {
        var rWebhookUrl = runContext.render(this.webhookUrl).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("webhookUrl is required: set it to your Clay table webhook URL"));
        var webhookUri = validateWebhookUrl(rWebhookUrl);
        var rAuthToken = runContext.render(this.authToken).as(String.class).orElse(null);
        var rChunkSize = runContext.render(this.chunkSize).as(Integer.class).orElse(100);
        var rFailOnPartialError = runContext.render(this.failOnPartialError).as(Boolean.class).orElse(true);

        if (rChunkSize < 1 || rChunkSize > MAX_CHUNK_SIZE) {
            throw new IllegalArgumentException(
                "chunkSize must be between 1 and " + MAX_CHUNK_SIZE + " but was " + rChunkSize + ": set `chunkSize` to a value in that range"
            );
        }

        List<Map<String, Object>> rRows;
        try {
            rRows = Data.from(this.rows)
                .read(runContext)
                .take(MAX_ROWS_PER_EXECUTION + 1L)
                .collectList()
                .block();
        } catch (RuntimeException e) {
            throw new IllegalArgumentException(
                "Unable to read rows: provide a record, a list of records, or a valid JSON/ION storage URI (" + e.getMessage() + ")", e
            );
        }

        if (rRows == null) {
            throw new IllegalArgumentException("rows could not be resolved: check that the `rows` expression returns a record or a list of records");
        }
        if (rRows.size() > MAX_ROWS_PER_EXECUTION) {
            throw new IllegalArgumentException(
                "Cannot send more than " + MAX_ROWS_PER_EXECUTION + " rows in one task execution: split the input across several executions or webhook sources"
            );
        }
        if (rRows.isEmpty()) {
            return Output.builder().rowCount(0L).chunkCount(0).failedChunks(List.of()).build();
        }

        var chunks = partition(rRows, rChunkSize);
        var failedChunks = new ArrayList<Integer>();
        var successfulRows = 0L;

        var httpConfiguration = httpConfiguration();
        var retryPolicy = new RetryPolicy(
            retriedStatusCodes(runContext, httpConfiguration),
            retriesTransportFailures(runContext, httpConfiguration),
            httpConfiguration.getRetry() != null ? httpConfiguration.getRetry().getMaxAttempts() : null
        );

        try (var client = HttpClient.builder()
            .runContext(runContext)
            .configuration(httpConfiguration)
            .build()) {
            for (var chunkIndex = 0; chunkIndex < chunks.size(); chunkIndex++) {
                var chunk = chunks.get(chunkIndex);
                try {
                    sendChunk(retryPolicy, client, webhookUri, rAuthToken, chunk, chunkIndex);
                    successfulRows += chunk.size();
                } catch (Exception e) {
                    if (e instanceof InterruptedException || e.getCause() instanceof InterruptedException) {
                        Thread.currentThread().interrupt();
                        throw e;
                    }
                    if (rFailOnPartialError) {
                        throw new IllegalStateException(
                            "Clay webhook request failed for chunk " + chunkIndex + ": " + e.getMessage()
                                + ". Check the row payload or set `failOnPartialError: false` to continue on failures.",
                            e
                        );
                    }
                    runContext.logger().warn("Clay webhook request failed for chunk {}: {}; continuing", chunkIndex, e.getMessage());
                    failedChunks.add(chunkIndex);
                }
            }
        }

        runContext.logger().info(
            "Clay push completed: {} of {} rows accepted across {} chunks; {} chunks failed",
            successfulRows, rRows.size(), chunks.size(), failedChunks.size()
        );
        return Output.builder()
            .rowCount(successfulRows)
            .chunkCount(chunks.size())
            .failedChunks(failedChunks)
            .build();
    }

    private static URI validateWebhookUrl(String value) {
        final var message = "webhookUrl must be a valid absolute HTTP(S) URL: set it to the webhook URL shown in your Clay table";
        URI uri;
        try {
            uri = URI.create(value);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(message, e);
        }
        if (!uri.isAbsolute() || uri.getHost() == null || !("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))) {
            throw new IllegalArgumentException(message);
        }
        return uri;
    }

    private static List<List<Map<String, Object>>> partition(List<Map<String, Object>> rows, int chunkSize) {
        var chunks = new ArrayList<List<Map<String, Object>>>((rows.size() + chunkSize - 1) / chunkSize);
        for (var start = 0; start < rows.size(); start += chunkSize) {
            chunks.add(rows.subList(start, Math.min(start + chunkSize, rows.size())));
        }
        return chunks;
    }

    /**
     * The HTTP client runs the retry of each chunk. Anything the user set in {@link #options} is kept; unset parts
     * get the plugin defaults, which keep its former behavior.
     */
    HttpConfiguration httpConfiguration() {
        var builder = this.options != null ? this.options.toBuilder() : HttpConfiguration.builder();
        // Core's builder fills the retry fields with its defaults, so a field equal to that default counts as unset.
        var defaults = HttpConfiguration.builder().build();

        if (this.options == null || this.options.getTimeout() == null) {
            builder.timeout(TIMEOUT);
        }

        if (this.options == null || isUnsetRetry(this.options.getRetry(), defaults.getRetry())) {
            builder.retry(RETRY_POLICY);
        }

        if (
            this.options == null || (this.options.getRetryOnStatusCodesByMethod() == null
                && Objects.equals(this.options.getRetryOnStatusCodes(), defaults.getRetryOnStatusCodes()))
        ) {
            // Core never retries a POST on a status code unless it has an entry here.
            builder.retryOnStatusCodesByMethod(Property.ofValue(Map.of(METHOD, RETRIABLE_STATUS_CODES)));
        }

        if (this.options == null || Objects.equals(this.options.getRetryableTransportFailureMethods(), defaults.getRetryableTransportFailureMethods())) {
            builder.retryableTransportFailureMethods(Property.ofValue(List.of(METHOD)));
        }

        // Core retries a status code only when the response is not allowed, so a failed response must throw.
        return builder
            .allowFailed(Property.ofValue(false))
            .allowedResponseCodes(null)
            .build();
    }

    private static boolean isUnsetRetry(AbstractRetry retry, AbstractRetry coreDefault) {
        if (retry == null) {
            return true;
        }
        return retry instanceof Exponential e && coreDefault instanceof Exponential d
            && Objects.equals(e.getInterval(), d.getInterval())
            && Objects.equals(e.getMaxInterval(), d.getMaxInterval())
            && Objects.equals(e.getDelayFactor(), d.getDelayFactor())
            && Objects.equals(e.getMaxAttempts(), d.getMaxAttempts());
    }

    // Mirrors how core picks the status codes it retries for a method.
    @SuppressWarnings("unchecked")
    private static List<Integer> retriedStatusCodes(RunContext runContext, HttpConfiguration configuration) throws IllegalVariableEvaluationException {
        if (configuration.getRetryOnStatusCodesByMethod() != null) {
            Map<String, List<Integer>> byMethod = runContext.render(configuration.getRetryOnStatusCodesByMethod()).asMap(String.class, List.class);
            for (var entry : byMethod.entrySet()) {
                if (entry.getKey().equalsIgnoreCase(METHOD)) {
                    return entry.getValue();
                }
            }
        }
        return List.of();
    }

    private static boolean retriesTransportFailures(RunContext runContext, HttpConfiguration configuration) throws IllegalVariableEvaluationException {
        return runContext.render(configuration.getRetryableTransportFailureMethods()).asList(String.class).stream()
            .anyMatch(method -> method.toUpperCase(Locale.ROOT).equals(METHOD));
    }

    /** What the HTTP client retries for the webhook call, to word the error of a failed chunk. */
    private record RetryPolicy(List<Integer> statusCodes, boolean transportFailures, Integer maxAttempts) {
        String exhausted() {
            return maxAttempts != null ? " after " + maxAttempts + " attempts" : " after retrying";
        }
    }

    private static void sendChunk(
        RetryPolicy retryPolicy,
        HttpClient client,
        URI webhookUri,
        String authToken,
        List<Map<String, Object>> rows,
        int chunkIndex
    ) throws IllegalVariableEvaluationException {
        var requestBuilder = HttpRequest.builder()
            .method(METHOD)
            .uri(webhookUri)
            .body(HttpRequest.JsonRequestBody.builder().content(rows).build());

        if (authToken != null && !authToken.isBlank()) {
            requestBuilder.addHeader("Authorization", "Bearer " + authToken);
        }

        HttpResponse<String> response;
        try {
            response = client.request(requestBuilder.build(), String.class);
        } catch (HttpClientResponseException e) {
            var statusCode = e.getResponse().getStatus().getCode();
            var summary = "Clay returned HTTP " + statusCode + " for chunk " + chunkIndex;
            var attempts = retryPolicy.statusCodes().contains(statusCode) ? retryPolicy.exhausted() : "";
            throw new IllegalStateException(summary + attempts + bodyExcerpt(responseBody(e)), e);
        } catch (HttpClientRequestException e) {
            // Core always retries a refused connection, since the request never reached Clay, but never a TLS handshake failure.
            var retried = retryPolicy.transportFailures() && !(e.getCause() instanceof SSLHandshakeException)
                || e.getCause() instanceof ConnectException;
            throw new IllegalStateException(
                "Clay webhook is unreachable for chunk " + chunkIndex + " (" + e.getMessage() + ")" + (retried ? retryPolicy.exhausted() : ""), e
            );
        } catch (HttpClientException e) {
            throw new IllegalStateException("Clay webhook is unreachable for chunk " + chunkIndex + " (" + e.getMessage() + ")", e);
        }

        var statusCode = response.getStatus().getCode();
        if (statusCode < 200 || statusCode >= 300) {
            throw new IllegalStateException("Clay returned HTTP " + statusCode + " for chunk " + chunkIndex + bodyExcerpt(response.getBody()));
        }
    }

    private static String responseBody(HttpClientResponseException e) {
        return switch (e.getResponse().getBody()) {
            case byte[] bytes -> new String(bytes, StandardCharsets.UTF_8);
            case String string -> string;
            case null, default -> null;
        };
    }

    private static String bodyExcerpt(String body) {
        if (body == null || body.isBlank()) {
            return "";
        }
        var trimmed = body.strip();
        return ": " + (trimmed.length() > ERROR_BODY_EXCERPT_LENGTH ? trimmed.substring(0, ERROR_BODY_EXCERPT_LENGTH) + "..." : trimmed);
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Number of rows accepted by Clay",
            description = """
                Rows contained in the chunks Clay accepted. Rows from failed chunks are excluded."""
        )
        private final Long rowCount;

        @Schema(
            title = "Number of logical chunks submitted",
            description = """
                Logical chunks the input was split into using `chunkSize`. \
                This is not the number of raw HTTP attempts: retries are not counted."""
        )
        private final Integer chunkCount;

        @Schema(
            title = "Zero-based indices of failed chunks",
            description = """
                Chunks that still failed after retries. Only populated when `failOnPartialError` is false."""
        )
        private final List<Integer> failedChunks;
    }
}
