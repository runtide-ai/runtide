// SPDX-License-Identifier: Apache-2.0
// Official Anthropic C# SDK compatibility smoke against a local Runtide server.

using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using Anthropic;
using Anthropic.Core;
using Anthropic.Exceptions;
using Anthropic.Models.Beta.Agents;
using Anthropic.Models.Beta.Agents.Versions;
using Anthropic.Models.Beta.Environments;
using Anthropic.Models.Beta.Files;
using Anthropic.Models.Beta.Sessions;
using Anthropic.Models.Beta.Sessions.Events;

sealed class SmokeException(string message) : Exception(message);

static class Program
{
    const string DefaultBaseUrl = "http://127.0.0.1:8080";

    static void Check(bool condition, string message)
    {
        if (!condition)
        {
            throw new SmokeException(message);
        }
    }

    static async Task ExpectStatus(
        Func<Task> action,
        HttpStatusCode expected,
        string label
    )
    {
        try
        {
            await action();
        }
        catch (AnthropicApiException exc)
        {
            Check(
                exc.StatusCode == expected,
                $"{label}: expected HTTP {(int)expected}, got {(int)exc.StatusCode}"
            );
            Check(
                exc.Body.ValueKind == JsonValueKind.Object,
                $"{label}: error body is not an object"
            );
            Check(
                exc.Body.TryGetProperty("type", out var envelopeType)
                    && envelopeType.ValueKind == JsonValueKind.String
                    && envelopeType.GetString() == "error",
                $"{label}: missing error envelope type"
            );
            Check(
                exc.Body.TryGetProperty("error", out var inner)
                    && inner.ValueKind == JsonValueKind.Object,
                $"{label}: missing error object"
            );
            Check(
                !string.IsNullOrEmpty(exc.ApiMessage),
                $"{label}: missing error message"
            );
            return;
        }
        throw new SmokeException($"{label}: expected HTTP {(int)expected}, got success");
    }

    static async Task<int> Main()
    {
        var apiKey = Environment.GetEnvironmentVariable("RUNTIDE_API_KEY");
        if (string.IsNullOrWhiteSpace(apiKey))
        {
            Console.Error.WriteLine("RUNTIDE_API_KEY is required");
            return 2;
        }
        var baseUrl = Environment.GetEnvironmentVariable("RUNTIDE_BASE_URL");
        if (string.IsNullOrWhiteSpace(baseUrl))
        {
            baseUrl = DefaultBaseUrl;
        }
        var sseTimeout = TimeSpan.FromMilliseconds(15000);
        var sseTimeoutEnv = Environment.GetEnvironmentVariable("RUNTIDE_SMOKE_SSE_TIMEOUT_MS");
        if (!string.IsNullOrWhiteSpace(sseTimeoutEnv))
        {
            if (
                !double.TryParse(
                    sseTimeoutEnv,
                    NumberStyles.Float,
                    CultureInfo.InvariantCulture,
                    out var sseTimeoutMs
                )
                || sseTimeoutMs <= 0
            )
            {
                Console.Error.WriteLine(
                    "RUNTIDE_SMOKE_SSE_TIMEOUT_MS must be a positive number"
                );
                return 2;
            }
            sseTimeout = TimeSpan.FromMilliseconds(sseTimeoutMs);
        }

        var stamp = $"{DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()}-{Guid.NewGuid():N}";
        var cleanup = new List<Func<Task>>();
        var exitCode = 0;

        using var client = new AnthropicClient
        {
            ApiKey = apiKey,
            BaseUrl = baseUrl,
            MaxRetries = 0,
            Timeout = TimeSpan.FromSeconds(30),
            StreamIdleTimeout = sseTimeout + TimeSpan.FromSeconds(5),
        };

        try
        {
            await RunSmoke(client, cleanup, stamp, sseTimeout);
            Console.WriteLine("C# SDK smoke passed");
        }
        catch (Exception exc)
        {
            Console.Error.WriteLine(exc.Message);
            exitCode = 1;
        }
        finally
        {
            for (var index = cleanup.Count - 1; index >= 0; index--)
            {
                try
                {
                    await cleanup[index]();
                }
                catch
                {
                    // Best-effort cleanup; CI uses a disposable database.
                }
            }
        }
        return exitCode;
    }

    static async Task RunSmoke(
        AnthropicClient client,
        List<Func<Task>> cleanup,
        string stamp,
        TimeSpan sseTimeout
    )
    {
        // Error envelope: unsupported cloud environments are rejected.
        await ExpectStatus(
            async () =>
            {
                await client.Beta.Environments.Create(
                    new EnvironmentCreateParams
                    {
                        Name = $"sdk-smoke-cloud-{stamp}",
                        Config = new BetaCloudConfigParams(),
                    }
                );
            },
            HttpStatusCode.BadRequest,
            "cloud environment"
        );

        // Idempotency-Key replay.
        var idemKey = $"sdk-smoke-{stamp}";
        var envParams = new EnvironmentCreateParams
        {
            Name = $"sdk-smoke-env-{stamp}",
            Config = new BetaSelfHostedConfigParams(),
            Metadata = new Dictionary<string, string> { ["smoke"] = "1" },
        };
        var idempotentClient = client.WithOptions(options =>
            options with
            {
                ExtraHeaders = new Dictionary<string, string>
                {
                    ["Idempotency-Key"] = idemKey,
                },
            }
        );
        var env = await idempotentClient.Beta.Environments.Create(envParams);
        cleanup.Add(async () =>
        {
            await client.Beta.Environments.Delete(env.ID);
        });
        var envReplay = await idempotentClient.Beta.Environments.Create(envParams);
        Check(envReplay.ID == env.ID, "idempotent environment create returned a different id");
        var envList = await client.Beta.Environments.List(
            new EnvironmentListParams { Limit = 10 }
        );
        Check(
            envList.Items.Any(item => item.ID == env.ID),
            "environment list missing created item"
        );
        var envFetched = await client.Beta.Environments.Retrieve(env.ID);
        Check(envFetched.ID == env.ID, "environment retrieve mismatch");
        var envUpdated = await client.Beta.Environments.Update(
            env.ID,
            new EnvironmentUpdateParams { Description = "sdk smoke" }
        );
        Check(envUpdated.Description == "sdk smoke", "environment update mismatch");

        // Agent CRUD, versions, and optimistic concurrency.
        var agent = await client.Beta.Agents.Create(
            new AgentCreateParams
            {
                Name = $"sdk-smoke-agent-{stamp}",
                Description = "sdk smoke",
                Model = new BetaManagedAgentsModelConfigParams
                {
                    ID = BetaManagedAgentsModel.ClaudeSonnet4_6,
                },
                Tools = new Anthropic.Models.Beta.Agents.Tool[]
                {
                    new BetaManagedAgentsAgentToolset20260401Params(),
                },
                Metadata = new Dictionary<string, string> { ["smoke"] = "1" },
            }
        );
        cleanup.Add(async () =>
        {
            await client.Beta.Agents.Archive(agent.ID);
        });
        Check(agent.Version == 1, "new agent version should be 1");
        var agentFetched = await client.Beta.Agents.Retrieve(agent.ID);
        Check(agentFetched.ID == agent.ID, "agent retrieve mismatch");
        var agentList = await client.Beta.Agents.List(new AgentListParams { Limit = 10 });
        Check(
            agentList.Items.Any(item => item.ID == agent.ID),
            "agent list missing created item"
        );
        var agentUpdated = await client.Beta.Agents.Update(
            agent.ID,
            new AgentUpdateParams { Version = 1, Description = "sdk smoke v2" }
        );
        Check(agentUpdated.Version == 2, "agent update should create version 2");
        var versions = await client.Beta.Agents.Versions.List(
            agent.ID,
            new VersionListParams { Limit = 10 }
        );
        Check(
            versions.Items.Any(item => item.Version == 2),
            "agent versions missing v2"
        );

        // Files upload/list/metadata/download/delete.
        var fileContent = $"sdk smoke file {stamp}\n";
        var fileBytes = Encoding.UTF8.GetBytes(fileContent);
        var file = await client.Beta.Files.Upload(
            new FileUploadParams
            {
                File = new BinaryContent
                {
                    Stream = new MemoryStream(fileBytes),
                    FileName = $"smoke-{stamp}.txt",
                    ContentType = new MediaTypeHeaderValue("text/plain"),
                },
            }
        );
        cleanup.Add(async () =>
        {
            await client.Beta.Files.Delete(file.ID);
        });
        var metadata = await client.Beta.Files.RetrieveMetadata(file.ID);
        Check(metadata.ID == file.ID, "file metadata mismatch");
        Check(metadata.SizeBytes == fileBytes.Length, "file size mismatch");
        var files = await client.Beta.Files.List(new FileListParams { Limit = 10 });
        Check(
            files.Items.Any(item => item.ID == file.ID),
            "file list missing uploaded file"
        );
        using (var download = await client.Beta.Files.Download(file.ID))
        {
            var downloaded = await download.ReadAsString();
            Check(downloaded == fileContent, "file download content mismatch");
        }
        await client.Beta.Files.Delete(file.ID);

        // Session, SSE stream (message -> events -> interrupt), events, and CRUD/archive.
        var session = await client.Beta.Sessions.Create(
            new SessionCreateParams
            {
                Agent = agent.ID,
                EnvironmentID = env.ID,
                Title = "sdk smoke session",
                Metadata = new Dictionary<string, string> { ["quickstart"] = "sdk-compat" },
            }
        );
        cleanup.Add(async () =>
        {
            await client.Beta.Sessions.Delete(session.ID);
        });

        var sseCts = new CancellationTokenSource(sseTimeout + TimeSpan.FromSeconds(5));
        try
        {
            using var streamResponse = await client.Beta.Sessions.Events.WithRawResponse.StreamStreaming(
                session.ID,
                new EventStreamParams
                {
                    EventDeltas = new ApiEnum<string, BetaManagedAgentsDeltaType>[]
                    {
                        BetaManagedAgentsDeltaType.AgentMessage,
                        BetaManagedAgentsDeltaType.AgentThinking,
                    },
                },
                sseCts.Token
            );
            var sent = await client.Beta.Sessions.Events.Send(
                session.ID,
                new EventSendParams
                {
                    Events = new BetaManagedAgentsEventParams[]
                    {
                        new BetaManagedAgentsUserMessageEventParams(
                            new BetaManagedAgentsUserMessageEventParamsContent[]
                            {
                                new BetaManagedAgentsTextBlock("sdk smoke hello"),
                            }
                        ),
                    },
                },
                sseCts.Token
            );
            var sentData = sent.Data;
            if (sentData is null || sentData.Count == 0 || string.IsNullOrEmpty(sentData[0].ID))
            {
                throw new SmokeException("session SSE message send returned no events");
            }
            var messageId = sentData[0].ID;
            var sawMessage = false;
            var interruptSent = false;
            var sawInterrupt = false;
            await foreach (var streamingEvent in streamResponse.Enumerate(sseCts.Token))
            {
                var eventType = streamingEvent.Type.Raw();
                if (eventType == "user.message" && streamingEvent.ID == messageId)
                {
                    sawMessage = true;
                }
                if (sawMessage && !interruptSent)
                {
                    await client.Beta.Sessions.Events.Send(
                        session.ID,
                        new EventSendParams
                        {
                            Events = new BetaManagedAgentsEventParams[]
                            {
                                new BetaManagedAgentsUserInterruptEventParams(),
                            },
                        },
                        sseCts.Token
                    );
                    interruptSent = true;
                }
                if (eventType == "user.interrupt")
                {
                    sawInterrupt = true;
                    break;
                }
            }
            Check(sawMessage, "session SSE stream did not deliver user.message");
            Check(interruptSent, "session SSE stream did not send user.interrupt");
            Check(sawInterrupt, "session SSE stream did not deliver user.interrupt");
        }
        finally
        {
            sseCts.Dispose();
        }

        var listedEvents = await client.Beta.Sessions.Events.List(
            session.ID,
            new EventListParams { Limit = 100 }
        );
        Check(
            listedEvents.Items.Any(item => item.Type.Raw() == "user.message"),
            "event list missing user.message"
        );
        Check(
            listedEvents.Items.Any(item => item.Type.Raw() == "user.interrupt"),
            "event list missing interrupt"
        );

        var sessionFetched = await client.Beta.Sessions.Retrieve(session.ID);
        Check(sessionFetched.Title == "sdk smoke session", "session retrieve mismatch");
        var updatedSession = await client.Beta.Sessions.Update(
            session.ID,
            new SessionUpdateParams { Title = "sdk smoke renamed" }
        );
        Check(updatedSession.Title == "sdk smoke renamed", "session update mismatch");
        var sessionList = await client.Beta.Sessions.List(
            new SessionListParams { Limit = 10 }
        );
        Check(
            sessionList.Items.Any(item => item.ID == session.ID),
            "session list missing item"
        );
        var archivedSession = await client.Beta.Sessions.Archive(session.ID);
        Check(archivedSession.ArchivedAt is not null, "session archive missing archived_at");
        var archivedFetched = await client.Beta.Sessions.Retrieve(session.ID);
        Check(
            archivedFetched.ArchivedAt is not null,
            "archived session retrieve missing archived_at"
        );
    }
}
