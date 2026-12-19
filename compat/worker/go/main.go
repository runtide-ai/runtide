// SPDX-License-Identifier: Apache-2.0
// Official anthropic-sdk-go EnvironmentWorker compatibility smoke against local Runtide.

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/lib/environments"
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
	fmt.Println("Go EnvironmentWorker smoke passed")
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

	timeoutMs := 30000
	if raw := os.Getenv("RUNTIDE_WORKER_TIMEOUT_MS"); raw != "" {
		if _, err := fmt.Sscanf(raw, "%d", &timeoutMs); err != nil || timeoutMs <= 0 {
			return fmt.Errorf("invalid RUNTIDE_WORKER_TIMEOUT_MS %q", raw)
		}
	}
	timeout := time.Duration(timeoutMs) * time.Millisecond

	client := anthropic.NewClient(
		option.WithAPIKey(apiKey),
		option.WithBaseURL(baseURL),
		option.WithHeader("anthropic-beta", "managed-agents-2026-04-01"),
	)

	stamp := fmt.Sprintf("%d", time.Now().UnixNano())
	callCtx := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 30*time.Second)
	}

	envCtx, envCancel := callCtx()
	env, err := client.Beta.Environments.New(envCtx, anthropic.BetaEnvironmentNewParams{
		Name: fmt.Sprintf("official-worker-env-%s", stamp),
		Config: anthropic.BetaEnvironmentNewParamsConfigUnion{
			OfSelfHosted: &anthropic.BetaSelfHostedConfigParams{},
		},
	})
	envCancel()
	if err != nil {
		return fmt.Errorf("environment create: %w", err)
	}
	pushCleanup(func(ctx context.Context) error {
		_, err := client.Beta.Environments.Delete(ctx, env.ID, anthropic.BetaEnvironmentDeleteParams{})
		return err
	})

	envKey, err := createEnvironmentKey(baseURL, apiKey, env.ID)
	if err != nil {
		return err
	}

	agentCtx, agentCancel := callCtx()
	agent, err := client.Beta.Agents.New(agentCtx, anthropic.BetaAgentNewParams{
		Name: fmt.Sprintf("official-worker-agent-%s", stamp),
		Model: anthropic.BetaManagedAgentsModelConfigParams{
			ID: "claude-sonnet-4-6",
		},
		Tools: []anthropic.BetaAgentNewParamsToolUnion{{
			OfAgentToolset20260401: &anthropic.BetaManagedAgentsAgentToolset20260401Params{
				Type: anthropic.BetaManagedAgentsAgentToolset20260401ParamsTypeAgentToolset20260401,
			},
		}},
	})
	agentCancel()
	if err != nil {
		return fmt.Errorf("agent create: %w", err)
	}
	pushCleanup(func(ctx context.Context) error {
		_, err := client.Beta.Agents.Archive(ctx, agent.ID, anthropic.BetaAgentArchiveParams{})
		return err
	})

	sessionCtx, sessionCancel := callCtx()
	session, err := client.Beta.Sessions.New(sessionCtx, anthropic.BetaSessionNewParams{
		Agent: anthropic.BetaSessionNewParamsAgentUnion{
			OfString: anthropic.String(agent.ID),
		},
		EnvironmentID: env.ID,
		Title:         anthropic.String(fmt.Sprintf("official-worker-%s", stamp)),
	})
	sessionCancel()
	if err != nil {
		return fmt.Errorf("session create: %w", err)
	}
	pushCleanup(func(ctx context.Context) error {
		_, err := client.Beta.Sessions.Delete(ctx, session.ID, anthropic.BetaSessionDeleteParams{})
		return err
	})

	workdir, err := os.MkdirTemp("", "runtide-official-worker-")
	if err != nil {
		return fmt.Errorf("temp workdir: %w", err)
	}
	pushCleanup(func(context.Context) error {
		return os.RemoveAll(workdir)
	})
	markerPath := workdir + "/official-worker-marker.txt"

	workerClient := anthropic.NewClient(
		option.WithAPIKey("unused"),
		option.WithBaseURL(baseURL),
	)
	maxIdle := 500 * time.Millisecond
	worker := environments.NewEnvironmentWorker(workerClient, environments.EnvironmentWorkerOptions{
		EnvironmentID:      env.ID,
		EnvironmentKey:     envKey,
		Workdir:            workdir,
		WorkerID:           fmt.Sprintf("official-go-worker-%s", stamp),
		MaxIdle:            &maxIdle,
		MemorySyncInterval: -1 * time.Second,
	})

	workerCtx, workerCancel := context.WithCancel(context.Background())
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- worker.Run(workerCtx)
	}()
	pushCleanup(func(context.Context) error {
		workerCancel()
		select {
		case <-workerDone:
		case <-time.After(10 * time.Second):
		}
		return nil
	})

	sendCtx, sendCancel := callCtx()
	_, err = client.Beta.Sessions.Events.Send(sendCtx, session.ID, anthropic.BetaSessionEventSendParams{
		Events: []anthropic.BetaManagedAgentsEventParamsUnion{
			anthropic.BetaManagedAgentsEventParamsOfUserMessage([]anthropic.BetaManagedAgentsUserMessageEventParamsContentUnion{{
				OfText: &anthropic.BetaManagedAgentsTextBlockParam{
					Text: "run the worker smoke",
					Type: anthropic.BetaManagedAgentsTextBlockTypeText,
				},
			}}),
		},
	})
	sendCancel()
	if err != nil {
		return fmt.Errorf("session event send: %w", err)
	}

	deadline := time.Now().Add(timeout)
	sawMarker := false
	sawToolResult := false
	sawFinal := false
	for {
		if markerMatches(markerPath) {
			sawMarker = true
			eventsCtx, eventsCancel := context.WithTimeout(context.Background(), 15*time.Second)
			sawToolResult, sawFinal, err = sessionHasFinal(eventsCtx, client, session.ID)
			eventsCancel()
			if err != nil {
				return err
			}
			if sawToolResult && sawFinal {
				break
			}
		}
		if time.Now().After(deadline) {
			break
		}
		select {
		case workerErr := <-workerDone:
			if workerErr != nil {
				return fmt.Errorf("environment worker: %w", workerErr)
			}
			return errors.New("environment worker exited before the session finished")
		case <-time.After(200 * time.Millisecond):
		}
	}

	if !sawMarker {
		return errors.New("official worker did not execute the bash tool")
	}
	if !sawToolResult {
		return errors.New("session events missing user.tool_result")
	}
	if !sawFinal {
		return errors.New("session events missing final agent.message")
	}
	return nil
}

func markerMatches(path string) bool {
	content, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	return strings.TrimSpace(string(content)) == "official-worker-ok"
}

func sessionHasFinal(ctx context.Context, client anthropic.Client, sessionID string) (bool, bool, error) {
	events, err := client.Beta.Sessions.Events.List(ctx, sessionID, anthropic.BetaSessionEventListParams{
		Limit: anthropic.Int(100),
		Order: anthropic.BetaSessionEventListParamsOrderAsc,
	})
	if err != nil {
		return false, false, fmt.Errorf("session events list: %w", err)
	}
	sawToolResult := false
	sawFinal := false
	for _, event := range events.Data {
		if event.Type == "user.tool_result" {
			sawToolResult = true
		}
		if event.Type == "agent.message" {
			raw, err := json.Marshal(event)
			if err != nil {
				return false, false, fmt.Errorf("marshal session event: %w", err)
			}
			if strings.Contains(string(raw), "official-worker-done") {
				sawFinal = true
			}
		}
	}
	return sawToolResult, sawFinal, nil
}

func createEnvironmentKey(baseURL, adminKey, envID string) (string, error) {
	body, err := json.Marshal(map[string]any{})
	if err != nil {
		return "", err
	}
	req, err := http.NewRequest(
		http.MethodPost,
		fmt.Sprintf("%s/v1/runtide/admin/environments/%s/keys", strings.TrimRight(baseURL, "/"), envID),
		bytes.NewReader(body),
	)
	if err != nil {
		return "", fmt.Errorf("environment key request: %w", err)
	}
	req.Header.Set("content-type", "application/json")
	req.Header.Set("x-api-key", adminKey)
	req.Header.Set("anthropic-version", "2023-06-01")
	req.Header.Set("anthropic-beta", "managed-agents-2026-04-01")

	httpClient := &http.Client{Timeout: 15 * time.Second}
	resp, err := httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("environment key issue: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("environment key response: %w", err)
	}
	if resp.StatusCode >= 400 {
		return "", fmt.Errorf("environment key issue: status %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var payload struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return "", fmt.Errorf("environment key decode: %w", err)
	}
	if !strings.HasPrefix(payload.Key, "ma_env_") {
		return "", errors.New("environment key response missing ma_env_ key")
	}
	return payload.Key, nil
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
	cleanupStack = nil
}
