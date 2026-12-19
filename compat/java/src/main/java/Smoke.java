// SPDX-License-Identifier: Apache-2.0
// Official com.anthropic:anthropic-java compatibility smoke against a local Runtide server.

import com.anthropic.client.AnthropicClient;
import com.anthropic.client.okhttp.AnthropicOkHttpClient;
import com.anthropic.core.JsonValue;
import com.anthropic.core.MultipartField;
import com.anthropic.core.http.HttpResponse;
import com.anthropic.core.http.StreamResponse;
import com.anthropic.errors.AnthropicServiceException;
import com.anthropic.models.beta.agents.AgentCreateParams;
import com.anthropic.models.beta.agents.AgentListParams;
import com.anthropic.models.beta.agents.AgentUpdateParams;
import com.anthropic.models.beta.agents.BetaManagedAgentsAgent;
import com.anthropic.models.beta.agents.BetaManagedAgentsAgentToolset20260401Params;
import com.anthropic.models.beta.agents.BetaManagedAgentsModel;
import com.anthropic.models.beta.environments.BetaCloudConfigParams;
import com.anthropic.models.beta.environments.BetaEnvironment;
import com.anthropic.models.beta.environments.BetaSelfHostedConfigParams;
import com.anthropic.models.beta.environments.EnvironmentCreateParams;
import com.anthropic.models.beta.environments.EnvironmentListParams;
import com.anthropic.models.beta.environments.EnvironmentUpdateParams;
import com.anthropic.models.beta.files.BetaFileMetadata;
import com.anthropic.models.beta.files.FileListParams;
import com.anthropic.models.beta.files.FileUploadParams;
import com.anthropic.models.beta.memorystores.MemoryStoreCreateParams;
import com.anthropic.models.beta.memorystores.MemoryStoreListParams;
import com.anthropic.models.beta.memorystores.memories.BetaManagedAgentsMemory;
import com.anthropic.models.beta.memorystores.memories.BetaManagedAgentsMemoryListItem;
import com.anthropic.models.beta.memorystores.memories.BetaManagedAgentsMemoryView;
import com.anthropic.models.beta.memorystores.memories.BetaManagedAgentsPrecondition;
import com.anthropic.models.beta.memorystores.memories.MemoryCreateParams;
import com.anthropic.models.beta.memorystores.memories.MemoryDeleteParams;
import com.anthropic.models.beta.memorystores.memories.MemoryListParams;
import com.anthropic.models.beta.memorystores.memories.MemoryUpdateParams;
import com.anthropic.models.beta.memorystores.memoryversions.MemoryVersionListParams;
import com.anthropic.models.beta.sessions.BetaManagedAgentsSession;
import com.anthropic.models.beta.sessions.BetaManagedAgentsDeltaType;
import com.anthropic.models.beta.sessions.SessionCreateParams;
import com.anthropic.models.beta.sessions.SessionListParams;
import com.anthropic.models.beta.sessions.SessionUpdateParams;
import com.anthropic.models.beta.sessions.events.BetaManagedAgentsSessionEvent;
import com.anthropic.models.beta.sessions.events.BetaManagedAgentsStreamSessionEvents;
import com.anthropic.models.beta.sessions.events.BetaManagedAgentsUserInterruptEventParams;
import com.anthropic.models.beta.sessions.events.EventListParams;
import com.anthropic.models.beta.sessions.events.EventSendParams;
import com.anthropic.models.beta.sessions.events.EventStreamParams;
import com.anthropic.models.beta.skills.BetaSkill;
import com.anthropic.models.beta.skills.SkillCreateParams;
import com.anthropic.models.beta.skills.versions.BetaSkillVersion;
import com.anthropic.models.beta.skills.versions.VersionDownloadParams;
import com.anthropic.models.beta.vaults.BetaManagedAgentsVault;
import com.anthropic.models.beta.vaults.VaultCreateParams;
import com.anthropic.models.beta.vaults.credentials.BetaManagedAgentsCredential;
import com.anthropic.models.beta.vaults.credentials.BetaManagedAgentsStaticBearerCreateParams;
import com.anthropic.models.beta.vaults.credentials.CredentialCreateParams;
import com.anthropic.models.beta.vaults.credentials.CredentialRetrieveParams;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public final class Smoke {
  @FunctionalInterface
  private interface CleanupStep {
    void run() throws Exception;
  }

  @FunctionalInterface
  private interface ThrowingSupplier<T> {
    T get() throws Exception;
  }

  private static final class SseExecutor {
    private final ExecutorService executor = Executors.newCachedThreadPool();

    <T> T withTimeout(
        Callable<T> action, long timeoutMs, String label, Runnable onTimeout) throws Exception {
      Future<T> future = executor.submit(action);
      try {
        return future.get(timeoutMs, TimeUnit.MILLISECONDS);
      } catch (TimeoutException error) {
        if (onTimeout != null) {
          try {
            onTimeout.run();
          } catch (RuntimeException ignored) {
            // Best-effort cancellation.
          }
        }
        future.cancel(true);
        throw new IllegalStateException(label + " timed out after " + timeoutMs + "ms", error);
      } catch (ExecutionException error) {
        Throwable cause = error.getCause();
        if (cause instanceof Exception exception) {
          throw exception;
        }
        if (cause instanceof Error fatal) {
          throw fatal;
        }
        throw error;
      }
    }

    void close() {
      executor.shutdownNow();
    }
  }

  private static void check(boolean condition, String message) {
    if (!condition) {
      throw new AssertionError(message);
    }
  }

  private static String sha256Hex(String value) throws Exception {
    MessageDigest digest = MessageDigest.getInstance("SHA-256");
    return HexFormat.of().formatHex(digest.digest(value.getBytes(StandardCharsets.UTF_8)));
  }

  private static <T> T withTimeout(
      SseExecutor sse,
      ThrowingSupplier<T> supplier,
      long timeoutMs,
      String label,
      Runnable onTimeout)
      throws Exception {
    return sse.withTimeout(
        () -> {
          try {
            return supplier.get();
          } catch (Exception error) {
            throw error;
          } catch (Throwable fatal) {
            throw new RuntimeException(fatal);
          }
        },
        timeoutMs,
        label,
        onTimeout);
  }

  private static void withTimeout(
      SseExecutor sse, ThrowingSupplier<Void> supplier, long timeoutMs, String label)
      throws Exception {
    withTimeout(sse, supplier, timeoutMs, label, null);
  }

  @SuppressWarnings("unchecked")
  private static Map<String, JsonValue> objectOf(JsonValue value) {
    Object result = value.asObject().orElse(null);
    return result instanceof Map<?, ?> map ? (Map<String, JsonValue>) map : null;
  }

  private static String stringField(Map<String, JsonValue> object, String key) {
    JsonValue value = object.get(key);
    if (value == null) {
      return null;
    }
    Object result = value.asString().orElse(null);
    return result instanceof String string ? string : null;
  }

  private static AnthropicServiceException expectStatus(
      ThrowingSupplier<?> call, int expectedStatus, String label) {
    try {
      call.get();
      throw new AssertionError(label + ": expected HTTP " + expectedStatus + ", got success");
    } catch (AnthropicServiceException error) {
      check(
          error.statusCode() == expectedStatus,
          label + ": expected HTTP " + expectedStatus + ", got " + error.statusCode());
      Map<String, JsonValue> envelope = objectOf(error.body());
      check(envelope != null, label + ": error body is not a JSON object: " + error.body());
      check(
          "error".equals(stringField(envelope, "type")),
          label + ": missing error envelope type");
      JsonValue nestedValue = envelope.get("error");
      Map<String, JsonValue> inner = nestedValue == null ? null : objectOf(nestedValue);
      check(inner != null, label + ": missing nested error object");
      check(
          stringField(inner, "type") != null && !stringField(inner, "type").isEmpty(),
          label + ": missing nested error type");
      check(
          stringField(inner, "message") != null,
          label + ": missing nested error message");
      return error;
    } catch (AssertionError error) {
      throw error;
    } catch (Exception error) {
      throw new AssertionError(label + ": call failed unexpectedly", error);
    }
  }

  private static String errorType(AnthropicServiceException error) {
    Map<String, JsonValue> envelope = objectOf(error.body());
    if (envelope == null) {
      return "";
    }
    JsonValue nested = envelope.get("error");
    Map<String, JsonValue> inner = nested == null ? null : objectOf(nested);
    if (inner == null) {
      return "";
    }
    String type = stringField(inner, "type");
    return type == null ? "" : type;
  }

  private static MultipartField<InputStream> filePart(
      String filename, String contentType, String content) {
    byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
    return MultipartField.<InputStream>builder()
        .value(new ByteArrayInputStream(bytes))
        .filename(filename)
        .contentType(contentType)
        .build();
  }

  public static void main(String[] args) {
    String baseUrl =
        System.getenv("RUNTIDE_BASE_URL") == null || System.getenv("RUNTIDE_BASE_URL").isBlank()
            ? "http://127.0.0.1:8080"
            : System.getenv("RUNTIDE_BASE_URL");
    String apiKey = System.getenv("RUNTIDE_API_KEY");
    if (apiKey == null || apiKey.isBlank()) {
      System.err.println("RUNTIDE_API_KEY is required");
      System.exit(2);
      return;
    }

    long sseTimeoutMs = 15000L;
    String sseTimeoutEnv = System.getenv("RUNTIDE_SMOKE_SSE_TIMEOUT_MS");
    if (sseTimeoutEnv != null && !sseTimeoutEnv.isBlank()) {
      try {
        sseTimeoutMs = Long.parseLong(sseTimeoutEnv);
      } catch (NumberFormatException error) {
        System.err.println("RUNTIDE_SMOKE_SSE_TIMEOUT_MS must be an integer: " + sseTimeoutEnv);
        System.exit(2);
        return;
      }
    }

    String stamp = Long.toString(System.currentTimeMillis());
    List<CleanupStep> created = new ArrayList<>();
    SseExecutor sse = new SseExecutor();
    int exitCode = 0;
    AnthropicClient client =
        AnthropicOkHttpClient.builder().apiKey(apiKey).baseUrl(baseUrl).maxRetries(0).build();
    try {
      runSmoke(client, sse, stamp, sseTimeoutMs, created);
      System.out.println("Java SDK smoke passed");
    } catch (Throwable error) {
      error.printStackTrace(System.err);
      exitCode = 1;
    } finally {
      for (int index = created.size() - 1; index >= 0; index--) {
        try {
          created.get(index).run();
        } catch (Throwable ignored) {
          // Best-effort cleanup; CI uses a disposable database.
        }
      }
      sse.close();
      try {
        client.close();
      } catch (Throwable ignored) {
        // Best-effort shutdown.
      }
    }
    if (exitCode != 0) {
      System.exit(exitCode);
    }
  }

  private static void runSmoke(
      AnthropicClient client,
      SseExecutor sse,
      String stamp,
      long sseTimeoutMs,
      List<CleanupStep> created)
      throws Exception {
    // Error envelope: unsupported cloud environments are rejected.
    expectStatus(
        () ->
            client
                .beta()
                .environments()
                .create(
                    EnvironmentCreateParams.builder()
                        .name("sdk-smoke-cloud-" + stamp)
                        .config(
                            BetaCloudConfigParams.builder()
                                .type(JsonValue.from("cloud"))
                                .build())
                        .build()),
        400,
        "cloud environment");

    // Idempotency-Key replay.
    String idemKey = "sdk-smoke-" + stamp;
    EnvironmentCreateParams envParams =
        EnvironmentCreateParams.builder()
            .name("sdk-smoke-env-" + stamp)
            .config(
                BetaSelfHostedConfigParams.builder()
                    .type(JsonValue.from("self_hosted"))
                    .build())
            .metadata(
                EnvironmentCreateParams.Metadata.builder()
                    .putAdditionalProperty("smoke", JsonValue.from("1"))
                    .build())
            .putAdditionalHeader("Idempotency-Key", idemKey)
            .build();
    BetaEnvironment env = client.beta().environments().create(envParams);
    created.add(() -> client.beta().environments().delete(env.id()));
    BetaEnvironment envReplay = client.beta().environments().create(envParams);
    check(envReplay.id().equals(env.id()), "idempotent environment create returned a different id");
    List<BetaEnvironment> envList =
        client
            .beta()
            .environments()
            .list(EnvironmentListParams.builder().limit(10).build())
            .data();
    check(envList.stream().anyMatch(item -> item.id().equals(env.id())), "environment list missing created item");
    BetaEnvironment envFetched = client.beta().environments().retrieve(env.id());
    check(envFetched.id().equals(env.id()), "environment retrieve mismatch");
    BetaEnvironment envUpdated =
        client
            .beta()
            .environments()
            .update(
                env.id(),
                EnvironmentUpdateParams.builder().description("sdk smoke").build());
    check(
        "sdk smoke".equals(envUpdated.description().orElse(null)),
        "environment update mismatch");

    // Agent CRUD, versions, and optimistic concurrency.
    BetaManagedAgentsAgent agent =
        client
            .beta()
            .agents()
            .create(
                AgentCreateParams.builder()
                    .name("sdk-smoke-agent-" + stamp)
                    .model(BetaManagedAgentsModel.CLAUDE_SONNET_4_6)
                    .description("sdk smoke")
                    .addTool(
                        BetaManagedAgentsAgentToolset20260401Params.builder()
                            .type(JsonValue.from("agent_toolset_20260401"))
                            .build())
                    .metadata(
                        AgentCreateParams.Metadata.builder()
                            .putAdditionalProperty("smoke", JsonValue.from("1"))
                            .build())
                    .build());
    String agentId = agent.id();
    created.add(() -> client.beta().agents().archive(agentId));
    check(agent.version() == 1, "new agent version should be 1");
    BetaManagedAgentsAgent agentFetched = client.beta().agents().retrieve(agentId);
    check(agentFetched.id().equals(agentId), "agent retrieve mismatch");
    List<BetaManagedAgentsAgent> agentList =
        client
            .beta()
            .agents()
            .list(AgentListParams.builder().limit(10).build())
            .data();
    check(agentList.stream().anyMatch(item -> item.id().equals(agentId)), "agent list missing created item");
    BetaManagedAgentsAgent agentUpdated =
        client
            .beta()
            .agents()
            .update(
                agentId,
                AgentUpdateParams.builder().version(1).description("sdk smoke v2").build());
    check(agentUpdated.version() == 2, "agent update should create version 2");
    List<BetaManagedAgentsAgent> versions =
        client
            .beta()
            .agents()
            .versions()
            .list(
                agentId,
                com.anthropic.models.beta.agents.versions.VersionListParams.builder()
                    .limit(10)
                    .build())
            .data();
    check(
        versions.stream().anyMatch(item -> item.version() == 2),
        "agent versions missing v2");

    // Files upload/metadata/list/download/delete.
    String fileContent = "sdk smoke file " + stamp + "\n";
    String fileName = "smoke-" + stamp + ".txt";
    BetaFileMetadata file =
        client
            .beta()
            .files()
            .upload(
                FileUploadParams.builder()
                    .file(filePart(fileName, "text/plain", fileContent))
                    .build());
    String fileId = file.id();
    created.add(() -> client.beta().files().delete(fileId));
    BetaFileMetadata metadata = client.beta().files().retrieveMetadata(fileId);
    check(metadata.id().equals(fileId), "file metadata mismatch");
    check(
        metadata.sizeBytes() == fileContent.getBytes(StandardCharsets.UTF_8).length,
        "file size mismatch");
    List<BetaFileMetadata> files =
        client
            .beta()
            .files()
            .list(FileListParams.builder().limit(10).build())
            .data();
    check(files.stream().anyMatch(item -> item.id().equals(fileId)), "file list missing uploaded file");
    HttpResponse download = client.beta().files().download(fileId);
    byte[] downloaded;
    try (download) {
      downloaded = download.body().readAllBytes();
    }
    check(
        fileContent.equals(new String(downloaded, StandardCharsets.UTF_8)),
        "file download content mismatch");
    client.beta().files().delete(fileId);

    // Memory store and memories CRUD, versions, and delete precondition.
    var store =
        client
            .beta()
            .memoryStores()
            .create(
                MemoryStoreCreateParams.builder()
                    .name("sdk-smoke-store-" + stamp)
                    .description("sdk smoke")
                    .build());
    created.add(() -> client.beta().memoryStores().delete(store.id()));
    var storeFetched = client.beta().memoryStores().retrieve(store.id());
    check(storeFetched.id().equals(store.id()), "memory store retrieve mismatch");
    var stores =
        client
            .beta()
            .memoryStores()
            .list(MemoryStoreListParams.builder().limit(10).build())
            .data();
    check(stores.stream().anyMatch(item -> item.id().equals(store.id())), "memory store list missing item");
    BetaManagedAgentsMemory memory =
        client
            .beta()
            .memoryStores()
            .memories()
            .create(
                store.id(),
                MemoryCreateParams.builder()
                    .path("/notes/smoke-" + stamp + ".md")
                    .content("first")
                    .view(BetaManagedAgentsMemoryView.FULL)
                    .build());
    String memoryId = memory.id();
    created.add(
        () ->
            client
                .beta()
                .memoryStores()
                .memories()
                .delete(
                    memoryId,
                    MemoryDeleteParams.builder().memoryStoreId(store.id()).build()));
    check("first".equals(memory.content().orElse(null)), "memory create content mismatch");
    String memorySha = sha256Hex("second");
    BetaManagedAgentsMemory memoryUpdated =
        client
            .beta()
            .memoryStores()
            .memories()
            .update(
                memoryId,
                MemoryUpdateParams.builder()
                    .memoryStoreId(store.id())
                    .content("second")
                    .view(BetaManagedAgentsMemoryView.FULL)
                    .build());
    check("second".equals(memoryUpdated.content().orElse(null)), "memory update content mismatch");
    check(memoryUpdated.contentSha256().equals(memorySha), "memory update hash mismatch");
    List<BetaManagedAgentsMemoryListItem> memories =
        client
            .beta()
            .memoryStores()
            .memories()
            .list(store.id(), MemoryListParams.builder().limit(10).build())
            .data();
    check(
        memories.stream()
            .anyMatch(
                item ->
                    item.isMemory()
                        && item.asMemory().id().equals(memoryId)),
        "memory list missing item");
    var memoryVersions =
        client
            .beta()
            .memoryStores()
            .memoryVersions()
            .list(store.id(), MemoryVersionListParams.builder().limit(10).build())
            .data();
    check(
        memoryVersions.size() >= 2,
        "memory versions should include create and update");
    AnthropicServiceException preconditionFailure =
        expectStatus(
            () ->
                client
                    .beta()
                    .memoryStores()
                    .memories()
                    .delete(
                        memoryId,
                        MemoryDeleteParams.builder()
                            .memoryStoreId(store.id())
                            .expectedContentSha256("0".repeat(64))
                            .build()),
            409,
            "memory delete precondition");
    check(
        "memory_precondition_failed_error".equals(errorType(preconditionFailure)),
        "memory delete precondition error type mismatch");
    client
        .beta()
        .memoryStores()
        .memories()
        .delete(
            memoryId,
            MemoryDeleteParams.builder()
                .memoryStoreId(store.id())
                .expectedContentSha256(memoryUpdated.contentSha256())
                .build());
    client.beta().memoryStores().delete(store.id());

    // Skill creation, version listing/content, and retrieval.
    String skillManifest =
        "---\nname: sdk-smoke-" + stamp + "\ndescription: sdk smoke\n---\n# Smoke\n";
    BetaSkill skill =
        client
            .beta()
            .skills()
            .create(
                SkillCreateParams.builder()
                    .addFile(
                        filePart(
                            "sdk-smoke-" + stamp + "/SKILL.md",
                            "text/markdown",
                            skillManifest))
                    .displayName("sdk-smoke-" + stamp)
                    .build());
    String skillId = skill.id();
    created.add(() -> client.beta().skills().delete(skillId));
    BetaSkill skillFetched = client.beta().skills().retrieve(skillId);
    check(skillFetched.id().equals(skillId), "skill retrieve mismatch");
    List<BetaSkillVersion> skillVersions =
        client
            .beta()
            .skills()
            .versions()
            .list(
                skillId,
                com.anthropic.models.beta.skills.versions.VersionListParams.builder()
                    .limit(10)
                    .build())
            .data();
    check(!skillVersions.isEmpty(), "skill versions missing initial version");
    String skillVersionId = skill.latestVersionId();
    check(!skillVersionId.isBlank(), "skill latest version id missing");
    HttpResponse skillZip =
        client
            .beta()
            .skills()
            .versions()
            .download(
                skillVersionId,
                VersionDownloadParams.builder().skillId(skillId).build());
    byte[] zipBytes;
    try (skillZip) {
      zipBytes = skillZip.body().readAllBytes();
    }
    check(zipBytes.length > 0, "skill content download empty");
    client.beta().skills().delete(skillId);

    // Vaults and credentials.
    BetaManagedAgentsVault vault =
        client
            .beta()
            .vaults()
            .create(
                VaultCreateParams.builder()
                    .displayName("sdk-smoke-vault-" + stamp)
                    .metadata(
                        VaultCreateParams.Metadata.builder()
                            .putAdditionalProperty("smoke", JsonValue.from("1"))
                            .build())
                    .build());
    String vaultId = vault.id();
    created.add(() -> client.beta().vaults().delete(vaultId));
    BetaManagedAgentsVault vaultFetched = client.beta().vaults().retrieve(vaultId);
    check(vaultFetched.id().equals(vaultId), "vault retrieve mismatch");
    BetaManagedAgentsCredential credential =
        client
            .beta()
            .vaults()
            .credentials()
            .create(
                vaultId,
                CredentialCreateParams.builder()
                    .displayName("sdk-smoke-cred-" + stamp)
                    .auth(
                        BetaManagedAgentsStaticBearerCreateParams.builder()
                            .type(JsonValue.from("static_bearer"))
                            .token("sdk-smoke-secret")
                            .mcpServerUrl("https://example.invalid/mcp")
                            .build())
                    .build());
    check(credential.id().startsWith("vcrd_"), "credential id prefix mismatch");
    BetaManagedAgentsCredential credentialFetched =
        client
            .beta()
            .vaults()
            .credentials()
            .retrieve(
                credential.id(),
                CredentialRetrieveParams.builder().vaultId(vaultId).build());
    check(
        credentialFetched.id().equals(credential.id()),
        "credential retrieve mismatch");
    check(
        !credentialFetched.toString().contains("sdk-smoke-secret"),
        "secret leaked in credential response");
    client.beta().vaults().delete(vaultId);

    // Session, events, SSE tail, and session lifecycle.
    BetaManagedAgentsSession session =
        client
            .beta()
            .sessions()
            .create(
                SessionCreateParams.builder()
                    .agent(agentId)
                    .environmentId(env.id())
                    .title("sdk smoke session")
                    .metadata(
                        SessionCreateParams.Metadata.builder()
                            .putAdditionalProperty("quickstart", JsonValue.from("sdk-compat"))
                            .build())
                    .build());
    String sessionId = session.id();
    created.add(() -> client.beta().sessions().delete(sessionId));

    SseExecutor sseRunner = sse;
    StreamResponse<BetaManagedAgentsStreamSessionEvents> stream =
        withTimeout(
            sseRunner,
            () ->
                client
                    .beta()
                    .sessions()
                    .events()
                    .streamStreaming(
                        sessionId,
                        EventStreamParams.builder()
                            .eventDeltas(
                                List.of(
                                    BetaManagedAgentsDeltaType.AGENT_MESSAGE,
                                    BetaManagedAgentsDeltaType.AGENT_THINKING))
                            .build()),
            sseTimeoutMs,
            "session SSE stream open",
            null);
    boolean sawInterrupt = false;
    try {
      withTimeout(
          sseRunner,
          () -> {
            client
                .beta()
                .sessions()
                .events()
                .send(
                    sessionId,
                    EventSendParams.builder()
                        .addEvent(
                            BetaManagedAgentsUserInterruptEventParams.builder()
                                .type(JsonValue.from("user.interrupt"))
                                .build())
                        .build());
            return null;
          },
          sseTimeoutMs,
          "session event send");
      sawInterrupt =
          withTimeout(
              sseRunner,
              () -> {
                for (BetaManagedAgentsStreamSessionEvents event : stream) {
                  if (event.isUserInterrupt()) {
                    return true;
                  }
                }
                return false;
              },
              sseTimeoutMs,
              "session SSE event delivery",
              () -> {
                try {
                  stream.close();
                } catch (RuntimeException ignored) {
                  // Best-effort stream cancellation.
                }
              });
    } finally {
      try {
        stream.close();
      } catch (RuntimeException ignored) {
        // Best-effort stream close.
      }
    }
    check(sawInterrupt, "session SSE stream did not deliver user.interrupt");

    List<BetaManagedAgentsSessionEvent> sentEvents =
        client
            .beta()
            .sessions()
            .events()
            .list(
                sessionId,
                EventListParams.builder().limit(100).order(EventListParams.Order.ASC).build())
            .data();
    check(
        sentEvents.stream().anyMatch(BetaManagedAgentsSessionEvent::isUserInterrupt),
        "event list missing interrupt");
    BetaManagedAgentsSession sessionFetched = client.beta().sessions().retrieve(sessionId);
    check(
        "sdk smoke session".equals(sessionFetched.title().orElse(null)),
        "session retrieve mismatch");
    BetaManagedAgentsSession updatedSession =
        client
            .beta()
            .sessions()
            .update(
                sessionId,
                SessionUpdateParams.builder().title("sdk smoke renamed").build());
    check(
        "sdk smoke renamed".equals(updatedSession.title().orElse(null)),
        "session update mismatch");
    List<BetaManagedAgentsSession> sessionList =
        client
            .beta()
            .sessions()
            .list(SessionListParams.builder().limit(10).build())
            .data();
    check(
        sessionList.stream().anyMatch(item -> item.id().equals(sessionId)),
        "session list missing item");
    BetaManagedAgentsSession archivedSession = client.beta().sessions().archive(sessionId);
    check(
        archivedSession.archivedAt().isPresent(),
        "session archive missing archived_at");
    client.beta().sessions().delete(sessionId);

    client.beta().agents().archive(agentId);
    client.beta().environments().delete(env.id());
  }
}
