<?php
// SPDX-License-Identifier: Apache-2.0
// Official anthropic-ai/sdk PHP compatibility smoke against a local Runtide server.

declare(strict_types=1);

use Anthropic\Beta\Environments\BetaCloudConfigParams;
use Anthropic\Beta\Environments\BetaSelfHostedConfigParams;
use Anthropic\Client;
use Anthropic\Core\Exceptions\APIStatusException;
use Anthropic\Core\FileParam;

$autoload = __DIR__ . '/vendor/autoload.php';
if (!is_file($autoload)) {
    fwrite(STDERR, "vendor/autoload.php is missing; run composer install in compat/php\n");
    exit(2);
}
require $autoload;

const DEFAULT_BASE_URL = 'http://127.0.0.1:8080';

function check(bool $condition, string $message): void
{
    if (!$condition) {
        throw new RuntimeException($message);
    }
}

function expect_status(callable $action, int $expected, string $label): APIStatusException
{
    try {
        $action();
    } catch (APIStatusException $exc) {
        check(
            $exc->status === $expected,
            sprintf('%s: expected HTTP %d, got %d', $label, $expected, $exc->status ?? 0),
        );
        $body = $exc->body;
        check(is_array($body), sprintf('%s: error body is not an object', $label));
        check(
            ($body['type'] ?? null) === 'error',
            sprintf('%s: missing error envelope type', $label),
        );
        $inner = $body['error'] ?? null;
        check(is_array($inner), sprintf('%s: missing error object', $label));
        check(
            is_string($inner['type'] ?? null) && $inner['type'] !== '',
            sprintf('%s: missing error type', $label),
        );
        check(
            is_string($inner['message'] ?? null),
            sprintf('%s: missing error message', $label),
        );
        return $exc;
    }
    throw new RuntimeException(sprintf('%s: expected HTTP %d, got success', $label, $expected));
}

/**
 * @param list<callable(): void> $created
 */
function cleanup(array $created): void
{
    for ($index = count($created) - 1; $index >= 0; $index--) {
        try {
            $created[$index]();
        } catch (Throwable) {
            // Best-effort cleanup; CI uses a disposable database.
        }
    }
}

function run_stream_interrupt(Client $client, string $sessionId, float $sseTimeout): void
{
    $stream = $client->beta->sessions->events->streamStream(
        $sessionId,
        eventDeltas: ['agent.message', 'agent.thinking'],
        requestOptions: ['streamIdleTimeout' => $sseTimeout],
    );
    try {
        $sent = $client->beta->sessions->events->send(
            $sessionId,
            [
                [
                    'type' => 'user.message',
                    'content' => [['type' => 'text', 'text' => 'sdk smoke hello']],
                ],
            ],
        );
        check(
            is_array($sent->data) && count($sent->data) > 0,
            'session SSE message send returned no events',
        );
        $messageId = $sent->data[0]->id ?? null;
        check(is_string($messageId) && $messageId !== '', 'session SSE message missing id');

        $sawMessage = false;
        $interruptSent = false;
        $sawInterrupt = false;
        foreach ($stream as $event) {
            $type = $event->type ?? null;
            if ($type === 'user.message' && ($event->id ?? null) === $messageId) {
                $sawMessage = true;
            }
            if ($sawMessage && !$interruptSent) {
                $client->beta->sessions->events->send(
                    $sessionId,
                    [['type' => 'user.interrupt']],
                );
                $interruptSent = true;
            }
            if ($type === 'user.interrupt') {
                $sawInterrupt = true;
                break;
            }
        }
        check($sawMessage, 'session SSE stream did not deliver user.message');
        check($interruptSent, 'session SSE stream did not send user.interrupt');
        check($sawInterrupt, 'session SSE stream did not deliver user.interrupt');
    } finally {
        try {
            $stream->close();
        } catch (Throwable) {
            // Best-effort stream close.
        }
    }
}

function run_smoke(Client $client, array &$created, string $stamp, float $sseTimeout): void
{
    // Error envelope: unsupported cloud environments are rejected.
    expect_status(
        static function () use ($client, $stamp): void {
            $client->beta->environments->create(
                name: "sdk-smoke-cloud-$stamp",
                config: new BetaCloudConfigParams(),
            );
        },
        400,
        'cloud environment',
    );

    // Idempotency-Key replay.
    $idemKey = "sdk-smoke-$stamp";
    $envName = "sdk-smoke-env-$stamp";
    $envConfig = new BetaSelfHostedConfigParams();
    $idempotentOptions = [
        'extraHeaders' => [
            'Idempotency-Key' => $idemKey,
            'anthropic-beta' => 'managed-agents-2026-04-01',
        ],
    ];
    $env = $client->beta->environments->create(
        name: $envName,
        config: $envConfig,
        metadata: ['smoke' => '1'],
        requestOptions: $idempotentOptions,
    );
    $envId = $env->id;
    $created[] = static function () use ($client, $envId): void {
        $client->beta->environments->delete($envId);
    };
    $envReplay = $client->beta->environments->create(
        name: $envName,
        config: $envConfig,
        metadata: ['smoke' => '1'],
        requestOptions: $idempotentOptions,
    );
    check($envReplay->id === $envId, 'idempotent environment create returned a different id');
    $envList = $client->beta->environments->list(limit: 10);
    $envListed = false;
    foreach ($envList->data ?? [] as $item) {
        if ($item->id === $envId) {
            $envListed = true;
            break;
        }
    }
    check($envListed, 'environment list missing created item');
    $envFetched = $client->beta->environments->retrieve($envId);
    check($envFetched->id === $envId, 'environment retrieve mismatch');
    $envUpdated = $client->beta->environments->update($envId, description: 'sdk smoke');
    check($envUpdated->description === 'sdk smoke', 'environment update mismatch');

    // Agent CRUD, versions, and optimistic concurrency.
    $agent = $client->beta->agents->create(
        model: 'claude-sonnet-4-6',
        name: "sdk-smoke-agent-$stamp",
        description: 'sdk smoke',
        tools: [['type' => 'agent_toolset_20260401']],
        metadata: ['smoke' => '1'],
    );
    $agentId = $agent->id;
    $created[] = static function () use ($client, $agentId): void {
        $client->beta->agents->archive($agentId);
    };
    check($agent->version === 1, 'new agent version should be 1');
    $agentFetched = $client->beta->agents->retrieve($agentId);
    check($agentFetched->id === $agentId, 'agent retrieve mismatch');
    $agentList = $client->beta->agents->list(limit: 10);
    $agentListed = false;
    foreach ($agentList->data ?? [] as $item) {
        if ($item->id === $agentId) {
            $agentListed = true;
            break;
        }
    }
    check($agentListed, 'agent list missing created item');
    $agentUpdated = $client->beta->agents->update(
        $agentId,
        version: 1,
        description: 'sdk smoke v2',
    );
    check($agentUpdated->version === 2, 'agent update should create version 2');
    $versions = $client->beta->agents->versions->list($agentId, limit: 10);
    $foundVersion = false;
    foreach ($versions->data ?? [] as $item) {
        if ($item->version === 2) {
            $foundVersion = true;
            break;
        }
    }
    check($foundVersion, 'agent versions missing v2');

    // Files upload/list/metadata/download/delete.
    $fileContent = "sdk smoke file $stamp\n";
    $fileName = "smoke-$stamp.txt";
    $file = $client->beta->files->upload(
        file: FileParam::fromString($fileContent, $fileName, 'text/plain'),
    );
    $fileId = $file->id;
    $created[] = static function () use ($client, $fileId): void {
        $client->beta->files->delete($fileId);
    };
    $metadata = $client->beta->files->retrieveMetadata($fileId);
    check($metadata->id === $fileId, 'file metadata mismatch');
    check($metadata->sizeBytes === strlen($fileContent), 'file size mismatch');
    $files = $client->beta->files->list(limit: 10);
    $fileListed = false;
    foreach ($files->data ?? [] as $item) {
        if ($item->id === $fileId) {
            $fileListed = true;
            break;
        }
    }
    check($fileListed, 'file list missing uploaded file');
    $downloaded = $client->beta->files->download($fileId);
    check($downloaded === $fileContent, 'file download content mismatch');
    $client->beta->files->delete($fileId);

    // Session, SSE stream (message -> events -> interrupt), events, and CRUD/archive.
    $session = $client->beta->sessions->create(
        agent: $agentId,
        environmentID: $envId,
        title: 'sdk smoke session',
        metadata: ['quickstart' => 'sdk-compat'],
    );
    $sessionId = $session->id;
    $created[] = static function () use ($client, $sessionId): void {
        $client->beta->sessions->delete($sessionId);
    };
    run_stream_interrupt($client, $sessionId, $sseTimeout);

    $listedEvents = $client->beta->sessions->events->list($sessionId, limit: 100);
    $sawMessage = false;
    $sawInterrupt = false;
    foreach ($listedEvents->data ?? [] as $event) {
        if (($event->type ?? null) === 'user.message') {
            $sawMessage = true;
        }
        if (($event->type ?? null) === 'user.interrupt') {
            $sawInterrupt = true;
        }
    }
    check($sawMessage, 'event list missing user.message');
    check($sawInterrupt, 'event list missing interrupt');
    $sessionFetched = $client->beta->sessions->retrieve($sessionId);
    check($sessionFetched->title === 'sdk smoke session', 'session retrieve mismatch');
    $updatedSession = $client->beta->sessions->update($sessionId, title: 'sdk smoke renamed');
    check($updatedSession->title === 'sdk smoke renamed', 'session update mismatch');
    $sessionList = $client->beta->sessions->list(limit: 10);
    $sessionListed = false;
    foreach ($sessionList->data ?? [] as $item) {
        if ($item->id === $sessionId) {
            $sessionListed = true;
            break;
        }
    }
    check($sessionListed, 'session list missing item');
    $archivedSession = $client->beta->sessions->archive($sessionId);
    check($archivedSession->archivedAt !== null, 'session archive missing archived_at');
    $archivedFetched = $client->beta->sessions->retrieve($sessionId);
    check($archivedFetched->archivedAt !== null, 'archived session retrieve missing archived_at');
}

$apiKey = getenv('RUNTIDE_API_KEY');
if ($apiKey === false || $apiKey === '') {
    fwrite(STDERR, "RUNTIDE_API_KEY is required\n");
    exit(2);
}
$baseUrl = getenv('RUNTIDE_BASE_URL');
if ($baseUrl === false || $baseUrl === '') {
    $baseUrl = DEFAULT_BASE_URL;
}
$sseTimeoutMsEnv = getenv('RUNTIDE_SMOKE_SSE_TIMEOUT_MS');
$sseTimeoutMs = 15000.0;
if ($sseTimeoutMsEnv !== false && $sseTimeoutMsEnv !== '') {
    if (!is_numeric($sseTimeoutMsEnv) || (float) $sseTimeoutMsEnv <= 0) {
        fwrite(STDERR, "RUNTIDE_SMOKE_SSE_TIMEOUT_MS must be a positive number\n");
        exit(2);
    }
    $sseTimeoutMs = (float) $sseTimeoutMsEnv;
}
$sseTimeout = $sseTimeoutMs / 1000.0;
$stamp = sprintf('%d-%s', (int) floor(microtime(true) * 1000), bin2hex(random_bytes(4)));

$client = new Client(
    apiKey: $apiKey,
    baseUrl: $baseUrl,
    requestOptions: ['maxRetries' => 0, 'timeout' => 30.0],
);

$created = [];
$exitCode = 0;
try {
    run_smoke($client, $created, $stamp, $sseTimeout);
    fwrite(STDOUT, "PHP SDK smoke passed\n");
} catch (Throwable $exc) {
    fwrite(STDERR, $exc->getMessage() . "\n");
    $exitCode = 1;
} finally {
    cleanup($created);
    $client->close();
}
exit($exitCode);
