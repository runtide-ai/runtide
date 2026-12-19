#!/usr/bin/env ruby
# frozen_string_literal: true
# SPDX-License-Identifier: Apache-2.0
# Official anthropic Ruby SDK compatibility smoke against a local Runtide server.

require "anthropic"
require "securerandom"

BASE_URL = ENV.fetch("RUNTIDE_BASE_URL", "http://127.0.0.1:8080")
API_KEY = ENV["RUNTIDE_API_KEY"]
if API_KEY.nil? || API_KEY.empty?
  warn "RUNTIDE_API_KEY is required"
  exit 2
end

SSE_TIMEOUT_S = begin
  raw = ENV["RUNTIDE_SMOKE_SSE_TIMEOUT_MS"]
  if raw.nil? || raw.empty?
    15.0
  else
    value = Float(raw)
    raise ArgumentError if value <= 0

    value / 1000.0
  end
rescue ArgumentError
  warn "RUNTIDE_SMOKE_SSE_TIMEOUT_MS must be a positive number"
  exit 2
end

STAMP = "#{(Time.now.to_f * 1000).to_i}-#{SecureRandom.hex(4)}"
CREATED = []

client = Anthropic::Client.new(
  api_key: API_KEY,
  base_url: BASE_URL,
  max_retries: 0,
  timeout: 30.0
)

def assert_true(condition, message)
  raise message unless condition
end

def expect_status(expected, label)
  begin
    yield
  rescue Anthropic::Errors::APIStatusError => exc
    assert_true(exc.status == expected, "#{label}: expected HTTP #{expected}, got #{exc.status}")
    body = exc.body
    assert_true(body.is_a?(Hash), "#{label}: error body is not an object")
    envelope_type = body[:type] || body["type"]
    assert_true(envelope_type == :error || envelope_type == "error",
                "#{label}: missing error envelope type")
    inner = body[:error] || body["error"]
    assert_true(inner.is_a?(Hash), "#{label}: missing error object")
    message = inner[:message] || inner["message"]
    assert_true(message.is_a?(String), "#{label}: missing error message")
    return exc
  end
  raise "#{label}: expected HTTP #{expected}, got success"
end

def cleanup
  CREATED.reverse_each do |step|
    begin
      step.call
    rescue StandardError
      # Best-effort cleanup; CI uses a disposable database.
    end
  end
end

def run_stream_interrupt(client, session_id)
  stream = nil
  begin
    stream = client.beta.sessions.events.stream_events(
      session_id,
      {
        event_deltas: %w[agent.message agent.thinking],
        request_options: {
          timeout: SSE_TIMEOUT_S + 5.0,
          stream_idle_timeout: SSE_TIMEOUT_S
        }
      }
    )
    sent = client.beta.sessions.events.send_(
      session_id,
      {
        events: [
          {
            type: "user.message",
            content: [{ type: "text", text: "sdk smoke hello" }]
          }
        ]
      }
    )
    sent_events = sent.data
    assert_true(sent_events.is_a?(Array) && !sent_events.empty?,
                "session SSE message send returned no events")
    message_id = sent_events.first.id
    saw_message = false
    interrupt_sent = false
    saw_interrupt = false
    stream.each do |event|
      if event.type == :"user.message" && event.id == message_id
        saw_message = true
      end
      if saw_message && !interrupt_sent
        client.beta.sessions.events.send_(
          session_id,
          { events: [{ type: "user.interrupt" }] }
        )
        interrupt_sent = true
      end
      if event.type == :"user.interrupt"
        saw_interrupt = true
        break
      end
    end
    assert_true(saw_message, "session SSE stream did not deliver user.message")
    assert_true(interrupt_sent, "session SSE stream did not send user.interrupt")
    assert_true(saw_interrupt, "session SSE stream did not deliver user.interrupt")
  ensure
    begin
      stream&.close
    rescue StandardError
      # Best-effort stream close.
    end
  end
end

def main(client)
  # Error envelope: unsupported cloud environments are rejected.
  expect_status(400, "cloud environment") do
    client.beta.environments.create(
      { name: "sdk-smoke-cloud-#{STAMP}", config: { type: "cloud" } }
    )
  end

  # Idempotency-Key replay.
  idem_key = "sdk-smoke-#{STAMP}"
  env_params = {
    name: "sdk-smoke-env-#{STAMP}",
    config: { type: "self_hosted" },
    metadata: { smoke: "1" }
  }
  idem_options = {
    request_options: {
      extra_headers: {
        "Idempotency-Key" => idem_key,
        "anthropic-beta" => "managed-agents-2026-04-01"
      }
    }
  }
  env = client.beta.environments.create(env_params.merge(idem_options))
  CREATED << -> { client.beta.environments.delete(env.id) }
  env_replay = client.beta.environments.create(env_params.merge(idem_options))
  assert_true(env_replay.id == env.id,
              "idempotent environment create returned a different id")
  env_list = client.beta.environments.list({ limit: 10 }).data
  assert_true(env_list.any? { |item| item.id == env.id },
              "environment list missing created item")
  env_fetched = client.beta.environments.retrieve(env.id)
  assert_true(env_fetched.id == env.id, "environment retrieve mismatch")
  env_updated = client.beta.environments.update(env.id, { description: "sdk smoke" })
  assert_true(env_updated.description == "sdk smoke", "environment update mismatch")

  # Agent CRUD, versions, and optimistic concurrency.
  agent = client.beta.agents.create(
    {
      name: "sdk-smoke-agent-#{STAMP}",
      model: "claude-sonnet-4-6",
      description: "sdk smoke",
      tools: [{ type: "agent_toolset_20260401" }],
      metadata: { smoke: "1" }
    }
  )
  CREATED << -> { client.beta.agents.archive(agent.id) }
  assert_true(agent.version == 1, "new agent version should be 1")
  agent_fetched = client.beta.agents.retrieve(agent.id)
  assert_true(agent_fetched.id == agent.id, "agent retrieve mismatch")
  agent_list = client.beta.agents.list({ limit: 10 }).data
  assert_true(agent_list.any? { |item| item.id == agent.id },
              "agent list missing created item")
  agent_updated = client.beta.agents.update(
    agent.id,
    { version: 1, description: "sdk smoke v2" }
  )
  assert_true(agent_updated.version == 2, "agent update should create version 2")
  versions = client.beta.agents.versions.list(agent.id, { limit: 10 }).data
  assert_true(versions.any? { |item| item.version == 2 },
              "agent versions missing v2")

  # Files upload/list/metadata/download/delete.
  file_content = "sdk smoke file #{STAMP}\n"
  file = client.beta.files.upload(
    {
      file: Anthropic::FilePart.new(
        file_content,
        filename: "smoke-#{STAMP}.txt",
        content_type: "text/plain"
      )
    }
  )
  file_deleted = false
  CREATED << lambda do
    unless file_deleted
      client.beta.files.delete(file.id)
      file_deleted = true
    end
  end
  metadata = client.beta.files.retrieve_metadata(file.id)
  assert_true(metadata.id == file.id, "file metadata mismatch")
  assert_true(metadata.size_bytes == file_content.bytesize, "file size mismatch")
  files = client.beta.files.list({ limit: 10 }).data
  assert_true(files.any? { |item| item.id == file.id },
              "file list missing uploaded file")
  downloaded = client.beta.files.download(file.id).read
  assert_true(downloaded == file_content, "file download content mismatch")
  client.beta.files.delete(file.id)
  file_deleted = true

  # Session, SSE stream (message -> events -> interrupt), events, and CRUD/archive.
  session = client.beta.sessions.create(
    {
      agent: agent.id,
      environment_id: env.id,
      title: "sdk smoke session",
      metadata: { quickstart: "sdk-compat" }
    }
  )
  CREATED << -> { client.beta.sessions.delete(session.id) }
  run_stream_interrupt(client, session.id)

  listed_events = client.beta.sessions.events.list(session.id, { limit: 100, order: :asc }).data
  event_types = listed_events.map(&:type)
  assert_true(event_types.include?(:"user.message"), "event list missing user.message")
  assert_true(event_types.include?(:"user.interrupt"), "event list missing interrupt")
  session_fetched = client.beta.sessions.retrieve(session.id)
  assert_true(session_fetched.title == "sdk smoke session", "session retrieve mismatch")
  updated_session = client.beta.sessions.update(
    session.id,
    { title: "sdk smoke renamed" }
  )
  assert_true(updated_session.title == "sdk smoke renamed", "session update mismatch")
  session_list = client.beta.sessions.list({ limit: 10 }).data
  assert_true(session_list.any? { |item| item.id == session.id },
              "session list missing item")
  archived_session = client.beta.sessions.archive(session.id)
  assert_true(!archived_session.archived_at.nil?, "session archive missing archived_at")
  session_archived = client.beta.sessions.retrieve(session.id)
  assert_true(!session_archived.archived_at.nil?,
              "archived session retrieve missing archived_at")

  puts "Ruby SDK smoke passed"
end

exit_code = 0
begin
  main(client)
rescue StandardError => exc
  warn exc.message
  exit_code = 1
ensure
  cleanup
end
exit(exit_code)
