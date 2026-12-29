// SPDX-License-Identifier: Apache-2.0
// Official anthropic-sdk-go compatibility smoke against a local Runtide server.

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/option"
)

const defaultBaseURL = "http://127.0.0.1:8080"

var cleanupStack []func()

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		runCleanup()
		var codeErr exitCodeError
		if errors.As(err, &codeErr) {
			os.Exit(codeErr.code)
		}
		os.Exit(1)
	}
	runCleanup()
	fmt.Println("Go SDK smoke passed")
}

func run() error {
	baseURL := os.Getenv("RUNTIDE_BASE_URL")
	if baseURL == "" {
		baseURL = defaultBaseURL
	}
	apiKey := os.Getenv("RUNTIDE_API_KEY")
	if apiKey == "" {
		return exitCodeError{code: 2, msg: "RUNTIDE_API_KEY is required"}
	}
	client := anthropic.NewClient(
		option.WithAPIKey(apiKey),
		option.WithBaseURL(baseURL),
		option.WithMaxRetries(0),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	stamp := fmt.Sprintf("%d", time.Now().UnixNano())
	opCtx := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(ctx, 30*time.Second)
	}

	// Error envelope: unsupported cloud environments are rejected.
	cloudCtx, cloudCancel := opCtx()
	_, err := client.Beta.Environments.New(cloudCtx, anthropic.BetaEnvironmentNewParams{
		Name: fmt.Sprintf("sdk-smoke-cloud-%s", stamp),
		Config: anthropic.BetaEnvironmentNewParamsConfigUnion{
			OfCloud: &anthropic.BetaCloudConfigParams{},
		},
	})
	cloudCancel()
	apiErr, err := expectStatus(err, http.StatusBadRequest, "cloud environment")
	if err != nil {
		return err
	}
	if apiErr == nil {
		return errors.New("cloud environment: missing API error")
	}

	// Idempotency-Key replay.
	idemKey := fmt.Sprintf("sdk-smoke-%s", stamp)
	envParams := anthropic.BetaEnvironmentNewParams{
		Name: fmt.Sprintf("sdk-smoke-env-%s", stamp),
		Config: anthropic.BetaEnvironmentNewParamsConfigUnion{
			OfSelfHosted: &anthropic.BetaSelfHostedConfigParams{},
		},
		Metadata: map[string]string{"smoke": "1"},
	}
	envCtx, envCancel := opCtx()
	env, err := client.Beta.Environments.New(envCtx, envParams, option.WithHeader("Idempotency-Key", idemKey))
	envCancel()
	if err != nil {
		return fmt.Errorf("environment create: %w", err)
	}
	pushCleanup(func(ctx context.Context) error {
		_, err := client.Beta.Environments.Delete(ctx, env.ID, anthropic.BetaEnvironmentDeleteParams{})
		return err
	})
	envReplayCtx, envReplayCancel := opCtx()
	envReplay, err := client.Beta.Environments.New(envReplayCtx, envParams, option.WithHeader("Idempotency-Key", idemKey))
	envReplayCancel()
	if err != nil {
		return fmt.Errorf("environment idempotent replay: %w", err)
	}
	if envReplay.ID != env.ID {
		return errors.New("idempotent environment create returned a different id")
	}
	envListCtx, envListCancel := opCtx()
	envList, err := client.Beta.Environments.List(envListCtx, anthropic.BetaEnvironmentListParams{Limit: anthropic.Int(10)})
	envListCancel()
	if err != nil {
		return fmt.Errorf("environment list: %w", err)
	}
	if !hasEnv(envList.Data, env.ID) {
		return errors.New("environment list missing created item")
	}
	envGetCtx, envGetCancel := opCtx()
	envFetched, err := client.Beta.Environments.Get(envGetCtx, env.ID, anthropic.BetaEnvironmentGetParams{})
	envGetCancel()
	if err != nil {
		return fmt.Errorf("environment retrieve: %w", err)
	}
	if envFetched.ID != env.ID {
		return errors.New("environment retrieve mismatch")
	}
	envUpdateCtx, envUpdateCancel := opCtx()
	envUpdated, err := client.Beta.Environments.Update(envUpdateCtx, env.ID, anthropic.BetaEnvironmentUpdateParams{
		Description: anthropic.String("sdk smoke"),
	})
	envUpdateCancel()
	if err != nil {
		return fmt.Errorf("environment update: %w", err)
	}
	if envUpdated.Description != "sdk smoke" {
		return errors.New("environment update mismatch")
	}

	// Agent CRUD, versions, and optimistic concurrency.
	agentCtx, agentCancel := opCtx()
	agent, err := client.Beta.Agents.New(agentCtx, anthropic.BetaAgentNewParams{
		Name:        fmt.Sprintf("sdk-smoke-agent-%s", stamp),
		Description: anthropic.String("sdk smoke"),
		Model: anthropic.BetaManagedAgentsModelConfigParams{
			ID: "claude-sonnet-4-6",
		},
		Tools: []anthropic.BetaAgentNewParamsToolUnion{{
			OfAgentToolset20260401: &anthropic.BetaManagedAgentsAgentToolset20260401Params{
				Type: anthropic.BetaManagedAgentsAgentToolset20260401ParamsTypeAgentToolset20260401,
			},
		}},
		Metadata: map[string]string{"smoke": "1"},
	})
	agentCancel()
	if err != nil {
		return fmt.Errorf("agent create: %w", err)
	}
	pushCleanup(func(ctx context.Context) error {
		_, err := client.Beta.Agents.Archive(ctx, agent.ID, anthropic.BetaAgentArchiveParams{})
		return err
	})
	if agent.Version != 1 {
		return fmt.Errorf("new agent version should be 1, got %d", agent.Version)
	}
	agentGetCtx, agentGetCancel := opCtx()
	agentFetched, err := client.Beta.Agents.Get(agentGetCtx, agent.ID, anthropic.BetaAgentGetParams{})
	agentGetCancel()
	if err != nil {
		return fmt.Errorf("agent retrieve: %w", err)
	}
	if agentFetched.ID != agent.ID {
		return errors.New("agent retrieve mismatch")
	}
	agentListCtx, agentListCancel := opCtx()
	agentList, err := client.Beta.Agents.List(agentListCtx, anthropic.BetaAgentListParams{Limit: anthropic.Int(10)})
	agentListCancel()
	if err != nil {
		return fmt.Errorf("agent list: %w", err)
	}
	if !hasAgent(agentList.Data, agent.ID) {
		return errors.New("agent list missing created item")
	}
	agentUpdateCtx, agentUpdateCancel := opCtx()
	agentUpdated, err := client.Beta.Agents.Update(agentUpdateCtx, agent.ID, anthropic.BetaAgentUpdateParams{
		Version:     anthropic.Int(1),
		Description: anthropic.String("sdk smoke v2"),
	})
	agentUpdateCancel()
	if err != nil {
		return fmt.Errorf("agent update: %w", err)
	}
	if agentUpdated.Version != 2 {
		return fmt.Errorf("agent update should create version 2, got %d", agentUpdated.Version)
	}
	versionsCtx, versionsCancel := opCtx()
	versions, err := client.Beta.Agents.Versions.List(versionsCtx, agent.ID, anthropic.BetaAgentVersionListParams{Limit: anthropic.Int(10)})
	versionsCancel()
	if err != nil {
		return fmt.Errorf("agent versions list: %w", err)
	}
	if !hasAgentVersion(versions.Data, 2) {
		return errors.New("agent versions missing v2")
	}

	// Files upload/list/metadata/download/delete.
	fileContent := fmt.Sprintf("sdk smoke file %s\n", stamp)
	fileCtx, fileCancel := opCtx()
	file, err := client.Beta.Files.Upload(fileCtx, anthropic.BetaFileUploadParams{
		File: anthropic.File(strings.NewReader(fileContent), fmt.Sprintf("smoke-%s.txt", stamp), "text/plain"),
	})
	fileCancel()
	if err != nil {
		return fmt.Errorf("file upload: %w", err)
	}
	pushCleanup(func(ctx context.Context) error {
		_, err := client.Beta.Files.Delete(ctx, file.ID, anthropic.BetaFileDeleteParams{})
		return err
	})
	fileMetaCtx, fileMetaCancel := opCtx()
	metadata, err := client.Beta.Files.GetMetadata(fileMetaCtx, file.ID, anthropic.BetaFileGetMetadataParams{})
	fileMetaCancel()
	if err != nil {
		return fmt.Errorf("file metadata: %w", err)
	}
	if metadata.ID != file.ID {
		return errors.New("file metadata mismatch")
	}
	if metadata.SizeBytes != int64(len(fileContent)) {
		return fmt.Errorf("file size mismatch: expected %d, got %d", len(fileContent), metadata.SizeBytes)
	}
	fileListCtx, fileListCancel := opCtx()
	files, err := client.Beta.Files.List(fileListCtx, anthropic.BetaFileListParams{Limit: anthropic.Int(10)})
	fileListCancel()
	if err != nil {
		return fmt.Errorf("file list: %w", err)
	}
	if !hasFile(files.Data, file.ID) {
		return errors.New("file list missing uploaded file")
	}
	fileDownloadCtx, fileDownloadCancel := opCtx()
	download, err := client.Beta.Files.Download(fileDownloadCtx, file.ID, anthropic.BetaFileDownloadParams{})
	fileDownloadCancel()
	if err != nil {
		return fmt.Errorf("file download: %w", err)
	}
	downloaded, err := readResponseBody(download)
	if err != nil {
		return fmt.Errorf("file download body: %w", err)
	}
	if string(downloaded) != fileContent {
		return errors.New("file download content mismatch")
	}

	// Memory store and memories CRUD + version list.
	storeCtx, storeCancel := opCtx()
	store, err := client.Beta.MemoryStores.New(storeCtx, anthropic.BetaMemoryStoreNewParams{
		Name:        fmt.Sprintf("sdk-smoke-store-%s", stamp),
		Description: anthropic.String("sdk smoke"),
	})
	storeCancel()
	if err != nil {
		return fmt.Errorf("memory store create: %w", err)
	}
	pushCleanup(func(ctx context.Context) error {
		_, err := client.Beta.MemoryStores.Delete(ctx, store.ID, anthropic.BetaMemoryStoreDeleteParams{})
		return err
	})
	storeGetCtx, storeGetCancel := opCtx()
	storeFetched, err := client.Beta.MemoryStores.Get(storeGetCtx, store.ID, anthropic.BetaMemoryStoreGetParams{})
	storeGetCancel()
	if err != nil {
		return fmt.Errorf("memory store retrieve: %w", err)
	}
	if storeFetched.ID != store.ID {
		return errors.New("memory store retrieve mismatch")
	}
	storeListCtx, storeListCancel := opCtx()
	stores, err := client.Beta.MemoryStores.List(storeListCtx, anthropic.BetaMemoryStoreListParams{Limit: anthropic.Int(10)})
	storeListCancel()
	if err != nil {
		return fmt.Errorf("memory store list: %w", err)
	}
	if !hasMemoryStore(stores.Data, store.ID) {
		return errors.New("memory store list missing item")
	}
	memoryCtx, memoryCancel := opCtx()
	memory, err := client.Beta.MemoryStores.Memories.New(memoryCtx, store.ID, anthropic.BetaMemoryStoreMemoryNewParams{
		Path:    fmt.Sprintf("/notes/smoke-%s.md", stamp),
		Content: anthropic.String("first"),
		View:    anthropic.BetaManagedAgentsMemoryViewFull,
	})
	memoryCancel()
	if err != nil {
		return fmt.Errorf("memory create: %w", err)
	}
	pushCleanup(func(ctx context.Context) error {
		_, err := client.Beta.MemoryStores.Memories.Delete(ctx, memory.ID, anthropic.BetaMemoryStoreMemoryDeleteParams{
			MemoryStoreID:         store.ID,
			ExpectedContentSha256: anthropic.String(memory.ContentSha256),
		})
		return err
	})
	if memory.Content != "first" {
		return errors.New("memory create content mismatch")
	}
	memoryUpdateCtx, memoryUpdateCancel := opCtx()
	memoryUpdated, err := client.Beta.MemoryStores.Memories.Update(memoryUpdateCtx, memory.ID, anthropic.BetaMemoryStoreMemoryUpdateParams{
		MemoryStoreID: store.ID,
		Content:       anthropic.String("second"),
		View:          anthropic.BetaManagedAgentsMemoryViewFull,
	})
	memoryUpdateCancel()
	if err != nil {
		return fmt.Errorf("memory update: %w", err)
	}
	if memoryUpdated.Content != "second" {
		return errors.New("memory update content mismatch")
	}
	expectedSha := sha256.Sum256([]byte("second"))
	if memoryUpdated.ContentSha256 != hex.EncodeToString(expectedSha[:]) {
		return errors.New("memory update hash mismatch")
	}
	memoryGetCtx, memoryGetCancel := opCtx()
	memoryFetched, err := client.Beta.MemoryStores.Memories.Get(memoryGetCtx, memory.ID, anthropic.BetaMemoryStoreMemoryGetParams{
		MemoryStoreID: store.ID,
		View:          anthropic.BetaManagedAgentsMemoryViewFull,
	})
	memoryGetCancel()
	if err != nil {
		return fmt.Errorf("memory retrieve: %w", err)
	}
	if memoryFetched.Content != "second" {
		return errors.New("memory retrieve content mismatch")
	}
	memoriesCtx, memoriesCancel := opCtx()
	memories, err := client.Beta.MemoryStores.Memories.List(memoriesCtx, store.ID, anthropic.BetaMemoryStoreMemoryListParams{Limit: anthropic.Int(10)})
	memoriesCancel()
	if err != nil {
		return fmt.Errorf("memory list: %w", err)
	}
	if !hasMemory(memories.Data, memory.ID) {
		return errors.New("memory list missing item")
	}
	memVersionsCtx, memVersionsCancel := opCtx()
	memoryVersions, err := client.Beta.MemoryStores.MemoryVersions.List(memVersionsCtx, store.ID, anthropic.BetaMemoryStoreMemoryVersionListParams{
		MemoryID: anthropic.String(memory.ID),
		Limit:    anthropic.Int(10),
	})
	memVersionsCancel()
	if err != nil {
		return fmt.Errorf("memory versions list: %w", err)
	}
	if len(memoryVersions.Data) < 2 {
		return fmt.Errorf("memory versions should include create and update, got %d", len(memoryVersions.Data))
	}
	wrongSha := strings.Repeat("0", 64)
	memDeleteWrongCtx, memDeleteWrongCancel := opCtx()
	_, err = client.Beta.MemoryStores.Memories.Delete(memDeleteWrongCtx, memory.ID, anthropic.BetaMemoryStoreMemoryDeleteParams{
		MemoryStoreID:         store.ID,
		ExpectedContentSha256: anthropic.String(wrongSha),
	})
	memDeleteWrongCancel()
	if err := expectOnlyStatus(err, http.StatusConflict, "memory delete precondition"); err != nil {
		return err
	}
	memDeleteCtx, memDeleteCancel := opCtx()
	deletedMemory, err := client.Beta.MemoryStores.Memories.Delete(memDeleteCtx, memory.ID, anthropic.BetaMemoryStoreMemoryDeleteParams{
		MemoryStoreID:         store.ID,
		ExpectedContentSha256: anthropic.String(memoryUpdated.ContentSha256),
	})
	memDeleteCancel()
	if err != nil {
		return fmt.Errorf("memory delete: %w", err)
	}
	if deletedMemory.ID != memory.ID {
		return errors.New("memory delete response mismatch")
	}

	// Skill creation, version listing/content, and retrieval.
	skillManifest := fmt.Sprintf("---\nname: sdk-smoke-%s\ndescription: sdk smoke\n---\n# Smoke\n", stamp)
	skillCtx, skillCancel := opCtx()
	skill, err := client.Beta.Skills.New(skillCtx, anthropic.BetaSkillNewParams{
		Files: []io.Reader{
			anthropic.File(strings.NewReader(skillManifest), fmt.Sprintf("sdk-smoke-%s/SKILL.md", stamp), "text/markdown"),
		},
		DisplayName: anthropic.String(fmt.Sprintf("sdk-smoke-%s", stamp)),
	})
	skillCancel()
	if err != nil {
		return fmt.Errorf("skill create: %w", err)
	}
	pushCleanup(func(ctx context.Context) error {
		_, err := client.Beta.Skills.Delete(ctx, skill.ID, anthropic.BetaSkillDeleteParams{})
		return err
	})
	skillGetCtx, skillGetCancel := opCtx()
	skillFetched, err := client.Beta.Skills.Get(skillGetCtx, skill.ID, anthropic.BetaSkillGetParams{})
	skillGetCancel()
	if err != nil {
		return fmt.Errorf("skill retrieve: %w", err)
	}
	if skillFetched.ID != skill.ID {
		return errors.New("skill retrieve mismatch")
	}
	skillVersionsCtx, skillVersionsCancel := opCtx()
	skillVersions, err := client.Beta.Skills.Versions.List(skillVersionsCtx, skill.ID, anthropic.BetaSkillVersionListParams{Limit: anthropic.Int(10)})
	skillVersionsCancel()
	if err != nil {
		return fmt.Errorf("skill versions list: %w", err)
	}
	if len(skillVersions.Data) < 1 {
		return errors.New("skill versions missing initial version")
	}
	skillDownloadCtx, skillDownloadCancel := opCtx()
	skillZip, err := client.Beta.Skills.Versions.Download(skillDownloadCtx, skillVersions.Data[0].ID, anthropic.BetaSkillVersionDownloadParams{
		SkillID: skill.ID,
	})
	skillDownloadCancel()
	if err != nil {
		return fmt.Errorf("skill download: %w", err)
	}
	zipBytes, err := readResponseBody(skillZip)
	if err != nil {
		return fmt.Errorf("skill download body: %w", err)
	}
	if len(zipBytes) == 0 {
		return errors.New("skill content download empty")
	}

	// Vaults and credentials.
	vaultCtx, vaultCancel := opCtx()
	vault, err := client.Beta.Vaults.New(vaultCtx, anthropic.BetaVaultNewParams{
		DisplayName: fmt.Sprintf("sdk-smoke-vault-%s", stamp),
		Metadata:    map[string]string{"smoke": "1"},
	})
	vaultCancel()
	if err != nil {
		return fmt.Errorf("vault create: %w", err)
	}
	pushCleanup(func(ctx context.Context) error {
		_, err := client.Beta.Vaults.Delete(ctx, vault.ID, anthropic.BetaVaultDeleteParams{})
		return err
	})
	vaultGetCtx, vaultGetCancel := opCtx()
	vaultFetched, err := client.Beta.Vaults.Get(vaultGetCtx, vault.ID, anthropic.BetaVaultGetParams{})
	vaultGetCancel()
	if err != nil {
		return fmt.Errorf("vault retrieve: %w", err)
	}
	if vaultFetched.ID != vault.ID {
		return errors.New("vault retrieve mismatch")
	}
	credentialCtx, credentialCancel := opCtx()
	credential, err := client.Beta.Vaults.Credentials.New(credentialCtx, vault.ID, anthropic.BetaVaultCredentialNewParams{
		DisplayName: anthropic.String(fmt.Sprintf("sdk-smoke-cred-%s", stamp)),
		Auth: anthropic.BetaVaultCredentialNewParamsAuthUnion{
			OfStaticBearer: &anthropic.BetaManagedAgentsStaticBearerCreateParams{
				Type:         anthropic.BetaManagedAgentsStaticBearerCreateParamsTypeStaticBearer,
				Token:        "sdk-smoke-secret",
				MCPServerURL: "https://example.invalid/mcp",
			},
		},
	})
	credentialCancel()
	if err != nil {
		return fmt.Errorf("credential create: %w", err)
	}
	if !strings.HasPrefix(credential.ID, "vcrd_") {
		return fmt.Errorf("credential id prefix mismatch: %s", credential.ID)
	}
	credentialGetCtx, credentialGetCancel := opCtx()
	credentialFetched, err := client.Beta.Vaults.Credentials.Get(credentialGetCtx, credential.ID, anthropic.BetaVaultCredentialGetParams{
		VaultID: vault.ID,
	})
	credentialGetCancel()
	if err != nil {
		return fmt.Errorf("credential retrieve: %w", err)
	}
	if credentialFetched.ID != credential.ID {
		return errors.New("credential retrieve mismatch")
	}
	if strings.Contains(credentialFetched.RawJSON(), "sdk-smoke-secret") {
		return errors.New("secret leaked in credential response")
	}

	// Session, events, SSE tail, and session resources.
	sessionCtx, sessionCancel := opCtx()
	session, err := client.Beta.Sessions.New(sessionCtx, anthropic.BetaSessionNewParams{
		Agent: anthropic.BetaSessionNewParamsAgentUnion{
			OfString: anthropic.String(agent.ID),
		},
		EnvironmentID: env.ID,
		Title:         anthropic.String("sdk smoke session"),
		Metadata:      map[string]string{"quickstart": "sdk-compat"},
	})
	sessionCancel()
	if err != nil {
		return fmt.Errorf("session create: %w", err)
	}
	pushCleanup(func(ctx context.Context) error {
		_, err := client.Beta.Sessions.Delete(ctx, session.ID, anthropic.BetaSessionDeleteParams{})
		return err
	})

	sseTimeoutMs := 15000
	if raw := os.Getenv("RUNTIDE_SMOKE_SSE_TIMEOUT_MS"); raw != "" {
		if _, scanErr := fmt.Sscanf(raw, "%d", &sseTimeoutMs); scanErr != nil || sseTimeoutMs <= 0 {
			return fmt.Errorf("invalid RUNTIDE_SMOKE_SSE_TIMEOUT_MS %q", raw)
		}
	}
	sseTimeout := time.Duration(sseTimeoutMs) * time.Millisecond
	streamCtx, streamCancel := context.WithTimeout(ctx, sseTimeout)
	defer streamCancel()
	stream := client.Beta.Sessions.Events.StreamEvents(streamCtx, session.ID, anthropic.BetaSessionEventStreamParams{
		EventDeltas: []anthropic.BetaManagedAgentsDeltaType{
			anthropic.BetaManagedAgentsDeltaTypeAgentMessage,
			anthropic.BetaManagedAgentsDeltaTypeAgentThinking,
		},
	})
	if err := stream.Err(); err != nil {
		streamCancel()
		return fmt.Errorf("session SSE stream open: %w", err)
	}
	defer stream.Close()

	sendCtx, sendCancel := context.WithTimeout(ctx, sseTimeout)
	sent, err := client.Beta.Sessions.Events.Send(sendCtx, session.ID, anthropic.BetaSessionEventSendParams{
		Events: []anthropic.BetaManagedAgentsEventParamsUnion{
			anthropic.BetaManagedAgentsEventParamsOfUserInterrupt(anthropic.BetaManagedAgentsUserInterruptEventParamsTypeUserInterrupt),
		},
	})
	sendCancel()
	if err != nil {
		return fmt.Errorf("session event send: %w", err)
	}
	if len(sent.Data) != 1 {
		return fmt.Errorf("session event send returned %d events", len(sent.Data))
	}
	sawInterrupt := false
	for stream.Next() {
		if stream.Current().Type == "user.interrupt" {
			sawInterrupt = true
			break
		}
	}
	if !sawInterrupt {
		if streamErr := stream.Err(); streamErr != nil {
			return fmt.Errorf("session SSE stream did not deliver user.interrupt: %w", streamErr)
		}
		return errors.New("session SSE stream did not deliver user.interrupt")
	}
	_ = stream.Close()
	streamCancel()

	eventsCtx, eventsCancel := opCtx()
	sentEvents, err := client.Beta.Sessions.Events.List(eventsCtx, session.ID, anthropic.BetaSessionEventListParams{
		Limit: anthropic.Int(100),
		Order: anthropic.BetaSessionEventListParamsOrderAsc,
	})
	eventsCancel()
	if err != nil {
		return fmt.Errorf("session events list: %w", err)
	}
	if !hasSessionEvent(sentEvents.Data, "user.interrupt") {
		return errors.New("event list missing interrupt")
	}
	sessionGetCtx, sessionGetCancel := opCtx()
	sessionFetched, err := client.Beta.Sessions.Get(sessionGetCtx, session.ID, anthropic.BetaSessionGetParams{})
	sessionGetCancel()
	if err != nil {
		return fmt.Errorf("session retrieve: %w", err)
	}
	if sessionFetched.Title != "sdk smoke session" {
		return errors.New("session retrieve mismatch")
	}
	sessionUpdateCtx, sessionUpdateCancel := opCtx()
	updatedSession, err := client.Beta.Sessions.Update(sessionUpdateCtx, session.ID, anthropic.BetaSessionUpdateParams{
		Title: anthropic.String("sdk smoke renamed"),
	})
	sessionUpdateCancel()
	if err != nil {
		return fmt.Errorf("session update: %w", err)
	}
	if updatedSession.Title != "sdk smoke renamed" {
		return errors.New("session update mismatch")
	}
	sessionListCtx, sessionListCancel := opCtx()
	sessionList, err := client.Beta.Sessions.List(sessionListCtx, anthropic.BetaSessionListParams{Limit: anthropic.Int(10)})
	sessionListCancel()
	if err != nil {
		return fmt.Errorf("session list: %w", err)
	}
	if !hasSession(sessionList.Data, session.ID) {
		return errors.New("session list missing item")
	}
	archiveCtx, archiveCancel := opCtx()
	archivedSession, err := client.Beta.Sessions.Archive(archiveCtx, session.ID, anthropic.BetaSessionArchiveParams{})
	archiveCancel()
	if err != nil {
		return fmt.Errorf("session archive: %w", err)
	}
	if archivedSession.ID != session.ID {
		return errors.New("session archive mismatch")
	}

	return nil
}

type exitCodeError struct {
	code int
	msg  string
}

func (e exitCodeError) Error() string { return e.msg }

func pushCleanup(fn func(context.Context) error) {
	cleanupStack = append(cleanupStack, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = fn(ctx)
	})
}

func runCleanup() {
	for i := len(cleanupStack) - 1; i >= 0; i-- {
		cleanupStack[i]()
	}
}

func readResponseBody(resp *http.Response) ([]byte, error) {
	if resp == nil {
		return nil, errors.New("nil response")
	}
	defer resp.Body.Close()
	return io.ReadAll(resp.Body)
}

func expectStatus(err error, status int, label string) (*anthropic.Error, error) {
	if err == nil {
		return nil, fmt.Errorf("%s: expected HTTP %d, got success", label, status)
	}
	var apiErr *anthropic.Error
	if !errors.As(err, &apiErr) {
		return nil, fmt.Errorf("%s: expected HTTP %d, got non-API error: %v", label, status, err)
	}
	if apiErr.StatusCode != status {
		return nil, fmt.Errorf("%s: expected HTTP %d, got %d", label, status, apiErr.StatusCode)
	}
	raw := apiErr.RawJSON()
	var envelope struct {
		Type  string `json:"type"`
		Error struct {
			Type    string  `json:"type"`
			Message *string `json:"message"`
		} `json:"error"`
	}
	if unmarshalErr := json.Unmarshal([]byte(raw), &envelope); unmarshalErr != nil {
		return nil, fmt.Errorf("%s: invalid error envelope: %w (body: %s)", label, unmarshalErr, raw)
	}
	if envelope.Type != "error" {
		return nil, fmt.Errorf("%s: missing error envelope type (body: %s)", label, raw)
	}
	if envelope.Error.Type == "" {
		return nil, fmt.Errorf("%s: missing error type (body: %s)", label, raw)
	}
	if envelope.Error.Message == nil || *envelope.Error.Message == "" {
		return nil, fmt.Errorf("%s: missing error message (body: %s)", label, raw)
	}
	return apiErr, nil
}

func expectOnlyStatus(err error, status int, label string) error {
	_, expectErr := expectStatus(err, status, label)
	return expectErr
}

func hasEnv(items []anthropic.BetaEnvironment, id string) bool {
	for _, item := range items {
		if item.ID == id {
			return true
		}
	}
	return false
}

func hasAgent(items []anthropic.BetaManagedAgentsAgent, id string) bool {
	for _, item := range items {
		if item.ID == id {
			return true
		}
	}
	return false
}

func hasAgentVersion(items []anthropic.BetaManagedAgentsAgent, version int64) bool {
	for _, item := range items {
		if item.Version == version {
			return true
		}
	}
	return false
}

func hasFile(items []anthropic.BetaFileMetadata, id string) bool {
	for _, item := range items {
		if item.ID == id {
			return true
		}
	}
	return false
}

func hasMemoryStore(items []anthropic.BetaManagedAgentsMemoryStore, id string) bool {
	for _, item := range items {
		if item.ID == id {
			return true
		}
	}
	return false
}

func hasMemory(items []anthropic.BetaManagedAgentsMemoryListItemUnion, id string) bool {
	for _, item := range items {
		if item.ID == id {
			return true
		}
	}
	return false
}

func hasSession(items []anthropic.BetaManagedAgentsSession, id string) bool {
	for _, item := range items {
		if item.ID == id {
			return true
		}
	}
	return false
}

func hasSessionEvent(items []anthropic.BetaManagedAgentsSessionEventUnion, eventType string) bool {
	for _, item := range items {
		if item.Type == eventType {
			return true
		}
	}
	return false
}
