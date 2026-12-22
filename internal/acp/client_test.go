package acp

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/colinrgodsey/wackyacp/internal/harness"
	"github.com/colinrgodsey/wackyacp/internal/session"
	agentv1 "github.com/colinrgodsey/wackypub/pkg/agent/v1"
)

var (
	shimBinOnce sync.Once
	shimBinPath string
)

func getShimBin(t *testing.T) string {
	shimBinOnce.Do(func() {
		tmpDir, err := os.MkdirTemp("", "acpshimbin-test-*")
		if err != nil {
			t.Fatalf("creating temp dir: %v", err)
		}
		outPath := filepath.Join(tmpDir, "acpshimbin")
		cmd := exec.Command("go", "build", "-o", outPath, "../../testdata/acpshimbin")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("building acpshimbin fixture failed: %v\n%s", err, string(out))
		}
		shimBinPath = outPath
	})
	return shimBinPath
}

func startShimClient(t *testing.T, script string) (*Client, *harness.Process) {
	bin := getShimBin(t)
	ctx := context.Background()

	proc, err := harness.Start(ctx, harness.Config{
		Command:     bin,
		Args:        []string{"--script=" + script},
		AgentFolder: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("starting shim failed: %v", err)
	}

	t.Cleanup(func() {
		_ = proc.Close()
	})

	client := NewClient(proc.Stdin, proc.Stdout)
	return client, proc
}

func TestClient_Initialize(t *testing.T) {
	client, proc := startShimClient(t, "normal")
	defer proc.Close()

	ctx := context.Background()
	res, err := client.Initialize(ctx)
	if err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}

	if res.ProtocolVersion != 1 {
		t.Errorf("expected protocolVersion 1, got %d", res.ProtocolVersion)
	}
	if client.Capabilities.SessionCapabilities.Resume == nil {
		t.Errorf("expected resume capability true")
	}
}

func TestClient_EstablishSession_ResumeOk(t *testing.T) {
	client, proc := startShimClient(t, "resume-ok")
	defer proc.Close()

	ctx := context.Background()
	if _, err := client.Initialize(ctx); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}

	agentDir := t.TempDir()
	saved := &session.SessionData{
		SessionID:   "existing-session-123",
		AgentFolder: agentDir,
	}

	sessionID, _, err := client.EstablishSession(ctx, agentDir, saved)
	if err != nil {
		t.Fatalf("EstablishSession failed: %v", err)
	}
	if sessionID != "existing-session-123" {
		t.Errorf("expected resumed sessionID existing-session-123, got: %s", sessionID)
	}
}

func TestClient_EstablishSession_FailResume_FallbackLoad(t *testing.T) {
	client, proc := startShimClient(t, "fail-resume")
	defer proc.Close()

	ctx := context.Background()
	if _, err := client.Initialize(ctx); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}

	agentDir := t.TempDir()
	saved := &session.SessionData{
		SessionID:   "existing-session-456",
		AgentFolder: agentDir,
	}

	// Should attempt resume, fail, then attempt load and succeed
	sessionID, _, err := client.EstablishSession(ctx, agentDir, saved)
	if err != nil {
		t.Fatalf("EstablishSession failed: %v", err)
	}
	if sessionID != "existing-session-456" {
		t.Errorf("expected loaded sessionID existing-session-456, got: %s", sessionID)
	}
}

func TestClient_EstablishSession_FailLoad_FallbackNew(t *testing.T) {
	client, proc := startShimClient(t, "fail-load")
	defer proc.Close()

	ctx := context.Background()
	if _, err := client.Initialize(ctx); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}

	agentDir := t.TempDir()
	saved := &session.SessionData{
		SessionID:   "stale-session-789",
		AgentFolder: agentDir,
	}

	// Should attempt resume (fails), load (fails), then new (succeeds)
	sessionID, _, err := client.EstablishSession(ctx, agentDir, saved)
	if err != nil {
		t.Fatalf("EstablishSession failed: %v", err)
	}
	if sessionID != "shim-session-fail-load" {
		t.Errorf("expected new sessionID shim-session-fail-load, got: %s", sessionID)
	}

	// Verify session file was persisted
	persisted, err := session.ReadSession(agentDir)
	if err != nil {
		t.Fatalf("reading persisted session failed: %v", err)
	}
	if persisted.SessionID != "shim-session-fail-load" {
		t.Errorf("persisted sessionID mismatch: %s", persisted.SessionID)
	}
}

func TestClient_EstablishSession_HarnessMismatchFallsBackToNew(t *testing.T) {
	inReader, inWriter := io.Pipe()
	outReader, outWriter := io.Pipe()

	client := NewClient(outWriter, inReader)
	client.Capabilities.SessionCapabilities.Resume = any(true)

	go func() {
		scanner := bufio.NewScanner(outReader)
		for scanner.Scan() {
			line := scanner.Bytes()
			var req map[string]any
			if err := json.Unmarshal(line, &req); err != nil {
				continue
			}
			method, _ := req["method"].(string)
			id := req["id"]
			switch method {
			case "session/resume":
				// Return a mismatched agent_folder
				resp := map[string]any{
					"jsonrpc": "2.0",
					"id":      id,
					"result": map[string]any{
						"_meta": map[string]any{
							"agent_folder": "/different/agent/folder",
						},
					},
				}
				data, _ := json.Marshal(resp)
				_, _ = fmt.Fprintf(inWriter, "%s\n", data)
			case "session/new":
				resp := map[string]any{
					"jsonrpc": "2.0",
					"id":      id,
					"result": map[string]any{
						"sessionId": "fresh-session-after-mismatch",
					},
				}
				data, _ := json.Marshal(resp)
				_, _ = fmt.Fprintf(inWriter, "%s\n", data)
			}
		}
	}()

	agentDir := t.TempDir()
	saved := &session.SessionData{
		SessionID:   "old-session-123",
		AgentFolder: agentDir,
	}

	sessionID, warnings, err := client.EstablishSession(context.Background(), agentDir, saved)
	if err != nil {
		t.Fatalf("EstablishSession failed: %v", err)
	}
	if len(warnings) != 1 {
		t.Fatalf("expected 1 mismatch warning, got %d: %v", len(warnings), warnings)
	}
	if !strings.Contains(warnings[0].Error(), "session ownership mismatch on resume") {
		t.Errorf("warning = %q, want resume mismatch", warnings[0].Error())
	}
	if sessionID != "fresh-session-after-mismatch" {
		t.Errorf("expected fresh-session-after-mismatch, got: %s", sessionID)
	}

	_ = inWriter.Close()
	_ = outWriter.Close()
}

// TestClient_OverSizeFrameSurfacesError pins the scanner over-size path: an
// ACP frame larger than maxHarnessLine must surface as a turn error, not be
// silently dropped (the turn would otherwise hang or exit early without text).
func TestClient_OverSizeFrameSurfacesError(t *testing.T) {
	old := maxHarnessLine
	maxHarnessLine = 1024
	t.Cleanup(func() { maxHarnessLine = old })

	inReader, inWriter := io.Pipe()
	outReader, outWriter := io.Pipe()
	client := NewClient(outWriter, inReader)

	done := make(chan error, 1)
	go func() {
		_, err := client.Prompt(context.Background(), "sess-1", "hi", TurnCallbacks{})
		done <- err
	}()

	// Consume whatever the client writes (the session/prompt request), but
	// never answer it. Instead send a frame that exceeds the (shrunk) max line
	// while Prompt is waiting: the read loop hits the scanner limit, sets
	// client.err, and Prompt must surface it rather than hang.
	go func() {
		sc := bufio.NewScanner(outReader)
		for sc.Scan() {
			// drain
		}
	}()
	time.Sleep(30 * time.Millisecond)
	// Just past the scanner's 64KB initial buffer: the read loop consumes the
	// whole frame, trips ErrTooLong against the shrunk maxHarnessLine, and
	// surfaces it. A much larger write would wedge the io.Pipe because the
	// scanner stops reading as soon as it errors.
	go func() {
		_, _ = inWriter.Write([]byte(strings.Repeat("a", 64*1024+1) + "\n"))
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("over-size frame was silently dropped; Prompt returned nil error")
		}
		if !strings.Contains(err.Error(), "reading harness stdout") {
			t.Fatalf("error = %v, want scanner/reading error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Prompt did not return after over-size frame")
	}
}

func TestClient_Prompt_EmitUsage(t *testing.T) {
	client, proc := startShimClient(t, "emit-usage")
	defer proc.Close()

	ctx := context.Background()
	if _, err := client.Initialize(ctx); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}

	var chunks []string
	var warnings []string
	callbacks := TurnCallbacks{
		OnChunk: func(text string) error {
			chunks = append(chunks, text)
			return nil
		},
		OnWarning: func(w string) error {
			warnings = append(warnings, w)
			return nil
		},
	}

	res, err := client.Prompt(ctx, "session-usage", "test prompt", callbacks)
	if err != nil {
		t.Fatalf("Prompt failed: %v", err)
	}

	if len(chunks) == 0 {
		t.Fatalf("expected chunks, got none")
	}
	if res.Usage.TotalTokens != 150 {
		t.Errorf("expected TotalTokens 150, got %d", res.Usage.TotalTokens)
	}
	if res.Usage.PromptTokens != 100 {
		t.Errorf("expected PromptTokens 100, got %d", res.Usage.PromptTokens)
	}
	if res.Usage.CompletionTokens != 50 {
		t.Errorf("expected CompletionTokens 50, got %d", res.Usage.CompletionTokens)
	}
}

func TestClient_Prompt_AutoDenyPermission(t *testing.T) {
	client, proc := startShimClient(t, "hang-on-permission")
	defer proc.Close()

	ctx := context.Background()
	if _, err := client.Initialize(ctx); err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}

	var chunks []string
	var warnings []string
	var toolCalls []*agentv1.ToolCall
	var toolCallUpdates []*agentv1.ToolCallUpdate
	callbacks := TurnCallbacks{
		OnChunk: func(text string) error {
			chunks = append(chunks, text)
			return nil
		},
		OnWarning: func(w string) error {
			warnings = append(warnings, w)
			return nil
		},
		OnToolCall: func(tc *agentv1.ToolCall) error {
			toolCalls = append(toolCalls, tc)
			return nil
		},
		OnToolCallUpdate: func(tcu *agentv1.ToolCallUpdate) error {
			toolCallUpdates = append(toolCallUpdates, tcu)
			return nil
		},
	}

	res, err := client.Prompt(ctx, "session-perm", "test prompt", callbacks)
	if err != nil {
		t.Fatalf("Prompt failed: %v", err)
	}

	if res.StopReason != "end_turn" {
		t.Errorf("expected stopReason end_turn, got: %s", res.StopReason)
	}

	// Verify that permission request auto-denial surfaced a warning
	if len(warnings) == 0 {
		t.Fatalf("expected auto-deny warning, got none")
	}
	foundDenyWarning := false
	for _, w := range warnings {
		if strings.Contains(w, "auto-denied") {
			foundDenyWarning = true
			break
		}
	}
	if !foundDenyWarning {
		t.Errorf("expected auto-deny warning, got: %v", warnings)
	}

	// Verify that denied tool call and update were emitted
	if len(toolCalls) != 1 {
		t.Fatalf("expected 1 ToolCall, got %d", len(toolCalls))
	}
	if toolCalls[0].CallId != "call-1" || !toolCalls[0].Denied {
		t.Errorf("expected denied ToolCall with callId call-1, got: %+v", toolCalls[0])
	}
	if len(toolCallUpdates) != 1 {
		t.Fatalf("expected 1 ToolCallUpdate, got %d", len(toolCallUpdates))
	}
	if toolCallUpdates[0].CallId != "call-1" || toolCallUpdates[0].Status != ToolStatusDenied {
		t.Errorf("expected denied ToolCallUpdate with callId call-1, got: %+v", toolCallUpdates[0])
	}

	// Verify that the shim got the deny response and reported the outcome
	foundOutcomeChunk := false
	for _, c := range chunks {
		if strings.Contains(c, "permission outcome:") {
			foundOutcomeChunk = true
			break
		}
	}
	if !foundOutcomeChunk {
		t.Errorf("expected outcome chunk from shim, got: %v", chunks)
	}
}

type pipeMockHarness struct {
	t        *testing.T
	inWriter *io.PipeWriter
	scanner  *bufio.Scanner
}

func newPipeMockHarness(t *testing.T) (*Client, *pipeMockHarness, func()) {
	inReader, inWriter := io.Pipe()
	outReader, outWriter := io.Pipe()

	client := NewClient(outWriter, inReader)
	scanner := bufio.NewScanner(outReader)

	h := &pipeMockHarness{
		t:        t,
		inWriter: inWriter,
		scanner:  scanner,
	}

	cleanup := func() {
		_ = inWriter.Close()
		_ = outWriter.Close()
	}

	return client, h, cleanup
}

func (h *pipeMockHarness) readRequest() (map[string]any, int64) {
	if !h.scanner.Scan() {
		h.t.Fatalf("expected request, got scanner error: %v", h.scanner.Err())
	}
	var req map[string]any
	if err := json.Unmarshal(h.scanner.Bytes(), &req); err != nil {
		h.t.Fatalf("unmarshaling request: %v", err)
	}
	var id int64
	switch v := req["id"].(type) {
	case float64:
		id = int64(v)
	case int64:
		id = v
	}
	return req, id
}

func (h *pipeMockHarness) sendChunk(sessionID, text string) {
	h.sendUpdate(sessionID, map[string]any{
		"sessionUpdate": "agent_message_chunk",
		"content": map[string]any{
			"type": "text",
			"text": text,
		},
	})
}

func (h *pipeMockHarness) sendUpdate(sessionID string, update map[string]any) {
	notif := map[string]any{
		"jsonrpc": "2.0",
		"method":  "session/update",
		"params": map[string]any{
			"sessionId": sessionID,
			"update":    update,
		},
	}
	data, err := json.Marshal(notif)
	if err != nil {
		h.t.Fatalf("marshaling notif: %v", err)
	}
	_, _ = fmt.Fprintf(h.inWriter, "%s\n", data)
}

func (h *pipeMockHarness) sendPromptResponse(id int64, stopReason string) {
	resp := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"result": map[string]any{
			"stopReason": stopReason,
		},
	}
	data, err := json.Marshal(resp)
	if err != nil {
		h.t.Fatalf("marshaling response: %v", err)
	}
	_, _ = fmt.Fprintf(h.inWriter, "%s\n", data)
}

func TestClient_InformationalSessionUpdatesDoNotWarn(t *testing.T) {
	tests := []struct {
		name        string
		updateKind  string
		wantWarning string
	}{
		{name: "session info", updateKind: UpdateKindSessionInfoUpdate},
		{name: "available commands", updateKind: UpdateKindAvailableCommandsUpdate},
		{name: "agent thought", updateKind: UpdateKindAgentThoughtChunk},
		{name: "unknown update", updateKind: "future_unknown_update", wantWarning: "unmapped acp session update: future_unknown_update"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, mock, cleanup := newPipeMockHarness(t)
			defer cleanup()

			var (
				warningsMu sync.Mutex
				warnings   []string
			)
			callbacks := TurnCallbacks{
				OnWarning: func(warning string) error {
					warningsMu.Lock()
					warnings = append(warnings, warning)
					warningsMu.Unlock()
					return nil
				},
			}

			done := make(chan struct{})
			go func() {
				defer close(done)
				_, id := mock.readRequest()
				mock.sendUpdate("sess-1", map[string]any{"sessionUpdate": tt.updateKind})
				mock.sendPromptResponse(id, "end_turn")
			}()

			if _, err := client.Prompt(context.Background(), "sess-1", "hi", callbacks); err != nil {
				t.Fatalf("Prompt failed: %v", err)
			}
			<-done

			warningsMu.Lock()
			defer warningsMu.Unlock()
			if tt.wantWarning == "" {
				if len(warnings) != 0 {
					t.Fatalf("expected no warnings, got %v", warnings)
				}
				return
			}
			if len(warnings) != 1 || warnings[0] != tt.wantWarning {
				t.Fatalf("warnings = %v, want [%q]", warnings, tt.wantWarning)
			}
		})
	}
}

func TestClient_Coalesce_DeltaFragmentsJoinContiguously(t *testing.T) {
	client, harness, cleanup := newPipeMockHarness(t)
	defer cleanup()

	var (
		chunksMu sync.Mutex
		chunks   []string
	)
	callbacks := TurnCallbacks{
		OnChunk: func(text string) error {
			chunksMu.Lock()
			chunks = append(chunks, text)
			chunksMu.Unlock()
			return nil
		},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, id := harness.readRequest()
		harness.sendChunk("sess-1", "Hello, ")
		harness.sendChunk("sess-1", "world")
		harness.sendChunk("sess-1", "!")
		harness.sendPromptResponse(id, "end_turn")
	}()

	res, err := client.Prompt(context.Background(), "sess-1", "hi", callbacks)
	if err != nil {
		t.Fatalf("Prompt failed: %v", err)
	}
	if res.StopReason != "end_turn" {
		t.Errorf("expected end_turn, got %s", res.StopReason)
	}
	<-done

	chunksMu.Lock()
	defer chunksMu.Unlock()
	if len(chunks) != 1 {
		t.Fatalf("expected 1 coalesced chunk, got %d: %v", len(chunks), chunks)
	}
	if chunks[0] != "Hello, world!" {
		t.Errorf("expected 'Hello, world!', got %q", chunks[0])
	}
}

func TestClient_Coalesce_BoundaryFlushOnToolCall(t *testing.T) {
	client, harness, cleanup := newPipeMockHarness(t)
	defer cleanup()

	var (
		chunksMu sync.Mutex
		chunks   []string
	)
	callbacks := TurnCallbacks{
		OnChunk: func(text string) error {
			chunksMu.Lock()
			chunks = append(chunks, text)
			chunksMu.Unlock()
			return nil
		},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, id := harness.readRequest()
		// First logical message part
		harness.sendChunk("sess-1", "I will check ")
		harness.sendChunk("sess-1", "the file.")
		// Boundary 1: tool_call arrives
		harness.sendUpdate("sess-1", map[string]any{
			"sessionUpdate": "tool_call",
			"toolCallId":    "call-1",
			"title":         "read_file",
		})
		// Boundary 2: tool_call_update arrives
		harness.sendUpdate("sess-1", map[string]any{
			"sessionUpdate": "tool_call_update",
			"toolCallId":    "call-1",
			"status":        "completed",
		})
		// Second logical message part
		harness.sendChunk("sess-1", "The file has ")
		harness.sendChunk("sess-1", "3 lines.")
		// Boundary 3: usage_update arrives
		harness.sendUpdate("sess-1", map[string]any{
			"sessionUpdate": "usage_update",
			"used":          42,
		})
		// Third logical message part
		harness.sendChunk("sess-1", "All done.")
		harness.sendPromptResponse(id, "end_turn")
	}()

	res, err := client.Prompt(context.Background(), "sess-1", "do work", callbacks)
	if err != nil {
		t.Fatalf("Prompt failed: %v", err)
	}
	if res.StopReason != "end_turn" {
		t.Errorf("expected end_turn, got %s", res.StopReason)
	}
	<-done

	chunksMu.Lock()
	defer chunksMu.Unlock()
	// A tool call is a real boundary: text before it flushes before the call,
	// and the next text run starts with a blank-line separator. tool_call_update
	// and usage_update are interleaved notifications and must not split the
	// text run that follows.
	want := []string{
		"I will check the file.",
		"\n\nThe file has 3 lines.All done.",
	}
	if len(chunks) != len(want) {
		t.Fatalf("expected %d chunks, got %d: %v", len(want), len(chunks), chunks)
	}
	for i := range want {
		if chunks[i] != want[i] {
			t.Errorf("chunk %d: expected %q, got %q", i, want[i], chunks[i])
		}
	}
}

func TestClient_Coalesce_BoundaryFlushAtTurnEnd(t *testing.T) {
	client, harness, cleanup := newPipeMockHarness(t)
	defer cleanup()

	var (
		chunksMu sync.Mutex
		chunks   []string
	)
	callbacks := TurnCallbacks{
		OnChunk: func(text string) error {
			chunksMu.Lock()
			chunks = append(chunks, text)
			chunksMu.Unlock()
			return nil
		},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, id := harness.readRequest()
		harness.sendChunk("sess-1", "Single part across ")
		harness.sendChunk("sess-1", "multiple streaming deltas.")
		// No tool call or usage update - turn end should flush the buffer
		harness.sendPromptResponse(id, "end_turn")
	}()

	res, err := client.Prompt(context.Background(), "sess-1", "tell me", callbacks)
	if err != nil {
		t.Fatalf("Prompt failed: %v", err)
	}
	if res.StopReason != "end_turn" {
		t.Errorf("expected end_turn, got %s", res.StopReason)
	}
	<-done

	chunksMu.Lock()
	defer chunksMu.Unlock()
	if len(chunks) != 1 {
		t.Fatalf("expected 1 chunk at turn end, got %d: %v", len(chunks), chunks)
	}
	want := "Single part across multiple streaming deltas."
	if chunks[0] != want {
		t.Errorf("expected %q, got %q", want, chunks[0])
	}
}

// TestClient_Coalesce_LongStreamInterleavedNonTextUnsplit pins the
// garbled-streamed-output fix: a long answer streamed in many small deltas
// with usage/thought/tool updates interleaved must still be delivered as ONE
// byte-exact contiguous run (no mid-word or mid-run split from the non-text
// notifications).
func TestClient_Coalesce_LongStreamInterleavedNonTextUnsplit(t *testing.T) {
	client, harness, cleanup := newPipeMockHarness(t)
	defer cleanup()

	var (
		chunksMu sync.Mutex
		chunks   []string
	)
	callbacks := TurnCallbacks{
		OnChunk: func(text string) error {
			chunksMu.Lock()
			chunks = append(chunks, text)
			chunksMu.Unlock()
			return nil
		},
	}

	want := "The quick brown fox jumps over the lazy dog. The five boxing wizards jump quickly. " +
		"Pack my box with five dozen liquor jugs. Meanwhile the duplicitous giraffe quietly " +
		"observed every tumbling acrobat from behind the curtain."

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, id := harness.readRequest()
		// Stream the long run in small, mid-word-cutting deltas.
		parts := splitForTest(want, []int{7, 3, 13, 1, 9, 24, 2, 17, 5, 11, 6, 19, 4, 22, 8})
		for i, p := range parts {
			// Interleave non-text notifications between deltas: usage, thought,
			// session info, and a tool-call update that is not a boundary.
			if i%3 == 1 {
				harness.sendUpdate("sess-1", map[string]any{
					"sessionUpdate": "usage_update",
					"used":          100 + i,
				})
			}
			if i%4 == 2 {
				harness.sendUpdate("sess-1", map[string]any{
					"sessionUpdate": "agent_thought_chunk",
					"content": map[string]any{
						"type": "text",
						"text": "hmm",
					},
				})
			}
			harness.sendChunk("sess-1", p)
		}
		harness.sendPromptResponse(id, "end_turn")
	}()

	res, err := client.Prompt(context.Background(), "sess-1", "long answer please", callbacks)
	if err != nil {
		t.Fatalf("Prompt failed: %v", err)
	}
	if res.StopReason != "end_turn" {
		t.Errorf("expected end_turn, got %s", res.StopReason)
	}
	<-done

	chunksMu.Lock()
	defer chunksMu.Unlock()
	if len(chunks) != 1 {
		t.Fatalf("expected 1 contiguous chunk, got %d: %v", len(chunks), chunks)
	}
	if chunks[0] != want {
		t.Errorf("byte-exact delivery failed\ngot  %q\nwant %q", chunks[0], want)
	}
}

// TestClient_TextToolTextSeparatesParts pins the ACP part separator: text
// before a tool call flushes, and the text after the tool call must start
// with a blank-line separator, delivered as part of the next run.
func TestClient_TextToolTextSeparatesParts(t *testing.T) {
	client, harness, cleanup := newPipeMockHarness(t)
	defer cleanup()

	var (
		chunksMu sync.Mutex
		chunks   []string
	)
	callbacks := TurnCallbacks{
		OnChunk: func(text string) error {
			chunksMu.Lock()
			chunks = append(chunks, text)
			chunksMu.Unlock()
			return nil
		},
	}

	want := []string{
		"I will check the logs.",
		"\n\nDone, 3 errors found.",
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, id := harness.readRequest()
		harness.sendChunk("sess-1", "I will check ")
		harness.sendChunk("sess-1", "the logs.")
		harness.sendUpdate("sess-1", map[string]any{
			"sessionUpdate": "tool_call",
			"toolCallId":    "call-1",
			"title":         "Bash",
		})
		harness.sendUpdate("sess-1", map[string]any{
			"sessionUpdate": "tool_call_update",
			"toolCallId":    "call-1",
			"status":        "completed",
		})
		harness.sendChunk("sess-1", "Done, 3 errors ")
		harness.sendChunk("sess-1", "found.")
		harness.sendPromptResponse(id, "end_turn")
	}()

	if _, err := client.Prompt(context.Background(), "sess-1", "tail logs", callbacks); err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	<-done

	chunksMu.Lock()
	defer chunksMu.Unlock()
	if len(chunks) != len(want) {
		t.Fatalf("expected %d chunks, got %d: %v", len(want), len(chunks), chunks)
	}
	for i := range want {
		if chunks[i] != want[i] {
			t.Errorf("chunk %d = %q, want %q", i, chunks[i], want[i])
		}
	}
}

// TestClient_ToolCallFirstNoLeadingSeparator pins the emittedText gate: a reply
// that opens with a tool call (no text before it) must not begin with a blank-line separator.
func TestClient_ToolCallFirstNoLeadingSeparator(t *testing.T) {
	client, harness, cleanup := newPipeMockHarness(t)
	defer cleanup()

	var (
		chunksMu sync.Mutex
		chunks   []string
	)
	callbacks := TurnCallbacks{
		OnChunk: func(text string) error {
			chunksMu.Lock()
			chunks = append(chunks, text)
			chunksMu.Unlock()
			return nil
		},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, id := harness.readRequest()
		// No text before the tool call.
		harness.sendUpdate("sess-1", map[string]any{
			"sessionUpdate": "tool_call",
			"toolCallId":    "call-1",
			"title":         "Bash",
		})
		harness.sendUpdate("sess-1", map[string]any{
			"sessionUpdate": "tool_call_update",
			"toolCallId":    "call-1",
			"status":        "completed",
		})
		harness.sendChunk("sess-1", "Done, 3 errors found.")
		harness.sendPromptResponse(id, "end_turn")
	}()

	if _, err := client.Prompt(context.Background(), "sess-1", "tail logs", callbacks); err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	<-done

	chunksMu.Lock()
	defer chunksMu.Unlock()
	joined := ""
	for _, c := range chunks {
		joined += c
	}
	if joined != "Done, 3 errors found." {
		t.Fatalf("joined = %q, want no leading separator 'Done, 3 errors found.'", joined)
	}
}

// TestClient_PostToolTextStartsWithNewlineNormalizesJoin pins the separator
// normalization: when the post-tool text itself begins with "\n\n", the join
// must still be exactly one blank line between the runs, not three.
func TestClient_PostToolTextStartsWithNewlineNormalizesJoin(t *testing.T) {
	client, harness, cleanup := newPipeMockHarness(t)
	defer cleanup()

	var (
		chunksMu sync.Mutex
		chunks   []string
	)
	callbacks := TurnCallbacks{
		OnChunk: func(text string) error {
			chunksMu.Lock()
			chunks = append(chunks, text)
			chunksMu.Unlock()
			return nil
		},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, id := harness.readRequest()
		harness.sendChunk("sess-1", "I will check ")
		harness.sendChunk("sess-1", "the logs.")
		harness.sendUpdate("sess-1", map[string]any{
			"sessionUpdate": "tool_call",
			"toolCallId":    "call-1",
			"title":         "Bash",
		})
		harness.sendUpdate("sess-1", map[string]any{
			"sessionUpdate": "tool_call_update",
			"toolCallId":    "call-1",
			"status":        "completed",
		})
		// Post-tool text starts with \n\n.
		harness.sendChunk("sess-1", "\n\nDone, 3 errors found.")
		harness.sendPromptResponse(id, "end_turn")
	}()

	if _, err := client.Prompt(context.Background(), "sess-1", "tail logs", callbacks); err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	<-done

	chunksMu.Lock()
	defer chunksMu.Unlock()
	joined := ""
	for _, c := range chunks {
		joined += c
	}
	want := "I will check the logs.\n\nDone, 3 errors found."
	if joined != want {
		t.Fatalf("joined = %q, want exactly one blank line %q", joined, want)
	}
}

// TestClient_EmptyDeltaAfterToolCallKeepsSeparator pins the first blocking
// case: an empty delta after a tool call must not consume pendingSep, so the
// next text delta still joins with exactly one blank line.
func TestClient_EmptyDeltaAfterToolCallKeepsSeparator(t *testing.T) {
	client, harness, cleanup := newPipeMockHarness(t)
	defer cleanup()

	var (
		chunksMu sync.Mutex
		chunks   []string
	)
	callbacks := TurnCallbacks{
		OnChunk: func(text string) error {
			chunksMu.Lock()
			chunks = append(chunks, text)
			chunksMu.Unlock()
			return nil
		},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, id := harness.readRequest()
		harness.sendChunk("sess-1", "I will check ")
		harness.sendChunk("sess-1", "the logs.")
		harness.sendUpdate("sess-1", map[string]any{
			"sessionUpdate": "tool_call",
			"toolCallId":    "call-1",
			"title":         "Bash",
		})
		harness.sendUpdate("sess-1", map[string]any{
			"sessionUpdate": "tool_call_update",
			"toolCallId":    "call-1",
			"status":        "completed",
		})
		// Empty delta first: the separator must NOT be lost.
		harness.sendChunk("sess-1", "")
		harness.sendChunk("sess-1", "Done.")
		harness.sendPromptResponse(id, "end_turn")
	}()

	if _, err := client.Prompt(context.Background(), "sess-1", "tail logs", callbacks); err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	<-done

	chunksMu.Lock()
	defer chunksMu.Unlock()
	joined := ""
	for _, c := range chunks {
		joined += c
	}
	want := "I will check the logs.\n\nDone."
	if joined != want {
		t.Fatalf("joined = %q, want %q (empty delta must not lose the separator)", joined, want)
	}
}

// TestClient_SplitNewlinesAcrossDeltasSingleBlankLine pins the second blocking
// case: newlines split across two deltas after a tool call join as exactly one
// blank line, not three.
func TestClient_SplitNewlinesAcrossDeltasSingleBlankLine(t *testing.T) {
	client, harness, cleanup := newPipeMockHarness(t)
	defer cleanup()

	var (
		chunksMu sync.Mutex
		chunks   []string
	)
	callbacks := TurnCallbacks{
		OnChunk: func(text string) error {
			chunksMu.Lock()
			chunks = append(chunks, text)
			chunksMu.Unlock()
			return nil
		},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, id := harness.readRequest()
		harness.sendChunk("sess-1", "I will check ")
		harness.sendChunk("sess-1", "the logs.")
		harness.sendUpdate("sess-1", map[string]any{
			"sessionUpdate": "tool_call",
			"toolCallId":    "call-1",
			"title":         "Bash",
		})
		harness.sendUpdate("sess-1", map[string]any{
			"sessionUpdate": "tool_call_update",
			"toolCallId":    "call-1",
			"status":        "completed",
		})
		// Newlines split across two deltas: exactly one blank line.
		harness.sendChunk("sess-1", "\n")
		harness.sendChunk("sess-1", "\nDone.")
		harness.sendPromptResponse(id, "end_turn")
	}()

	if _, err := client.Prompt(context.Background(), "sess-1", "tail logs", callbacks); err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	<-done

	chunksMu.Lock()
	defer chunksMu.Unlock()
	joined := ""
	for _, c := range chunks {
		joined += c
	}
	want := "I will check the logs.\n\nDone."
	if joined != want {
		t.Fatalf("joined = %q, want %q (split newlines must yield one blank line)", joined, want)
	}
}

func TestClient_Coalesce_PerTurnResetNoBleed(t *testing.T) {
	client, harness, cleanup := newPipeMockHarness(t)
	defer cleanup()

	// Turn 1
	var (
		chunks1Mu sync.Mutex
		chunks1   []string
	)
	callbacks1 := TurnCallbacks{
		OnChunk: func(text string) error {
			chunks1Mu.Lock()
			chunks1 = append(chunks1, text)
			chunks1Mu.Unlock()
			return nil
		},
	}

	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		_, id := harness.readRequest()
		harness.sendChunk("sess-1", "Turn 1 fragment A, ")
		harness.sendChunk("sess-1", "Turn 1 fragment B.")
		harness.sendPromptResponse(id, "end_turn")
	}()

	_, err := client.Prompt(context.Background(), "sess-1", "turn 1", callbacks1)
	if err != nil {
		t.Fatalf("Turn 1 failed: %v", err)
	}
	<-done1

	chunks1Mu.Lock()
	if len(chunks1) != 1 || chunks1[0] != "Turn 1 fragment A, Turn 1 fragment B." {
		t.Fatalf("Turn 1 unexpected chunks: %v", chunks1)
	}
	chunks1Mu.Unlock()

	// Turn 2 on the same client and session
	var (
		chunks2Mu sync.Mutex
		chunks2   []string
	)
	callbacks2 := TurnCallbacks{
		OnChunk: func(text string) error {
			chunks2Mu.Lock()
			chunks2 = append(chunks2, text)
			chunks2Mu.Unlock()
			return nil
		},
	}

	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		_, id := harness.readRequest()
		harness.sendChunk("sess-1", "Turn 2 fresh text.")
		harness.sendPromptResponse(id, "end_turn")
	}()

	_, err = client.Prompt(context.Background(), "sess-1", "turn 2", callbacks2)
	if err != nil {
		t.Fatalf("Turn 2 failed: %v", err)
	}
	<-done2

	chunks2Mu.Lock()
	defer chunks2Mu.Unlock()
	if len(chunks2) != 1 {
		t.Fatalf("expected 1 chunk for Turn 2, got %d: %v", len(chunks2), chunks2)
	}
	if chunks2[0] != "Turn 2 fresh text." {
		t.Errorf("expected 'Turn 2 fresh text.', got %q (buffer bled from Turn 1)", chunks2[0])
	}
}

func TestClient_Coalesce_EmptyDeltaSafety(t *testing.T) {
	client, harness, cleanup := newPipeMockHarness(t)
	defer cleanup()

	var (
		chunksMu sync.Mutex
		chunks   []string
	)
	callbacks := TurnCallbacks{
		OnChunk: func(text string) error {
			chunksMu.Lock()
			chunks = append(chunks, text)
			chunksMu.Unlock()
			return nil
		},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, id := harness.readRequest()
		// Interleave empty deltas
		harness.sendChunk("sess-1", "")
		harness.sendChunk("sess-1", "alpha")
		harness.sendChunk("sess-1", "")
		harness.sendChunk("sess-1", " ")
		harness.sendChunk("sess-1", "")
		harness.sendChunk("sess-1", "beta")
		harness.sendChunk("sess-1", "")
		harness.sendPromptResponse(id, "end_turn")
	}()

	res, err := client.Prompt(context.Background(), "sess-1", "empty test", callbacks)
	if err != nil {
		t.Fatalf("Prompt failed: %v", err)
	}
	if res.StopReason != "end_turn" {
		t.Errorf("expected end_turn, got %s", res.StopReason)
	}
	<-done

	chunksMu.Lock()
	defer chunksMu.Unlock()
	if len(chunks) != 1 {
		t.Fatalf("expected 1 chunk, got %d: %v", len(chunks), chunks)
	}
	if chunks[0] != "alpha beta" {
		t.Errorf("expected 'alpha beta', got %q", chunks[0])
	}

	// Also verify that a turn with ONLY empty deltas emits zero chunks
	var emptyTurnChunks []string
	emptyCallbacks := TurnCallbacks{
		OnChunk: func(text string) error {
			emptyTurnChunks = append(emptyTurnChunks, text)
			return nil
		},
	}

	doneEmpty := make(chan struct{})
	go func() {
		defer close(doneEmpty)
		_, id := harness.readRequest()
		harness.sendChunk("sess-1", "")
		harness.sendChunk("sess-1", "")
		harness.sendPromptResponse(id, "end_turn")
	}()

	_, err = client.Prompt(context.Background(), "sess-1", "all empty", emptyCallbacks)
	if err != nil {
		t.Fatalf("Prompt failed: %v", err)
	}
	<-doneEmpty

	if len(emptyTurnChunks) != 0 {
		t.Errorf("expected 0 chunks for all-empty turn, got %d: %v", len(emptyTurnChunks), emptyTurnChunks)
	}
}

func TestClient_Coalesce_CancelSafety(t *testing.T) {
	client, harness, cleanup := newPipeMockHarness(t)
	defer cleanup()

	var (
		chunksMu sync.Mutex
		chunks   []string
	)
	callbacks := TurnCallbacks{
		OnChunk: func(text string) error {
			chunksMu.Lock()
			chunks = append(chunks, text)
			chunksMu.Unlock()
			return nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	reqReceived := make(chan struct{})
	trailingDone := make(chan struct{})
	promptDone := make(chan error, 1)

	go func() {
		_, _ = harness.readRequest()
		close(reqReceived)

		// Send delta before cancel
		harness.sendChunk("sess-cancel", "pre-cancel text")

		// Wait until cancel is triggered by main goroutine
		<-ctx.Done()

		// Send trailing notifications after cancel has occurred
		harness.sendChunk("sess-cancel", "trailing chunk after cancel")
		harness.sendUpdate("sess-cancel", map[string]any{
			"sessionUpdate": "tool_call",
			"title":         "trailing_tool",
		})
		close(trailingDone)
	}()

	go func() {
		_, err := client.Prompt(ctx, "sess-cancel", "cancel me", callbacks)
		promptDone <- err
	}()

	<-reqReceived
	// Give harness goroutine a moment to send the pre-cancel chunk
	time.Sleep(10 * time.Millisecond)

	cancel()

	err := <-promptDone
	if err == nil {
		t.Fatalf("expected error on cancelled Prompt, got nil")
	}
	<-trailingDone

	// Verify pre-cancel text was flushed cleanly and no data race occurred
	chunksMu.Lock()
	defer chunksMu.Unlock()
	for _, c := range chunks {
		if c == "" {
			t.Errorf("unexpected empty chunk emitted")
		}
	}
}

func TestClient_Permission_DisallowBug(t *testing.T) {
	client, harness, cleanup := newPipeMockHarness(t)
	defer cleanup()

	client.PermissionMode = "approve"

	req := map[string]any{
		"jsonrpc": "2.0",
		"id":      100,
		"method":  "session/request_permission",
		"params": map[string]any{
			"sessionId": "sess-perm-1",
			"toolCall": map[string]any{
				"toolCallId": "call_1",
				"title":      "Delete Everything",
			},
			"options": []map[string]any{
				{
					"optionId": "disallow_once",
					"name":     "Disallow",
					"kind":     "",
				},
			},
		},
	}
	data, _ := json.Marshal(req)
	_, _ = fmt.Fprintf(harness.inWriter, "%s\n", data)

	resp, id := harness.readRequest()
	if id != 100 {
		t.Fatalf("expected id 100, got %d", id)
	}
	result, ok := resp["result"].(map[string]any)
	if !ok {
		t.Fatalf("expected result object, got %v", resp)
	}
	outcome, ok := result["outcome"].(map[string]any)
	if !ok {
		t.Fatalf("expected outcome object, got %v", result)
	}
	if outcome["outcome"] != "cancelled" {
		t.Errorf("expected cancelled for Disallow option in approve mode, got %v", outcome["outcome"])
	}
	if outcome["optionId"] != nil {
		t.Errorf("expected nil optionId, got %v", outcome["optionId"])
	}
}

func TestClient_Permission_KindPriorityAndAllowMatch(t *testing.T) {
	client, harness, cleanup := newPipeMockHarness(t)
	defer cleanup()

	client.PermissionMode = "approve"

	// 1. Kind matches even if Name has nothing to do with allow
	req1 := map[string]any{
		"jsonrpc": "2.0",
		"id":      101,
		"method":  "session/request_permission",
		"params": map[string]any{
			"sessionId": "sess-perm-2",
			"toolCall": map[string]any{
				"toolCallId": "call_2",
				"title":      "Run tool",
			},
			"options": []map[string]any{
				{
					"optionId": "opt_kind_allow",
					"name":     "Proceed With Action",
					"kind":     "allow_once",
				},
			},
		},
	}
	data1, _ := json.Marshal(req1)
	_, _ = fmt.Fprintf(harness.inWriter, "%s\n", data1)

	resp1, _ := harness.readRequest()
	result1 := resp1["result"].(map[string]any)
	outcome1 := result1["outcome"].(map[string]any)
	if outcome1["outcome"] != "selected" || outcome1["optionId"] != "opt_kind_allow" {
		t.Errorf("expected opt_kind_allow selected, got %v", outcome1)
	}

	// 2. Token match on "Allow" when Kind is missing
	req2 := map[string]any{
		"jsonrpc": "2.0",
		"id":      102,
		"method":  "session/request_permission",
		"params": map[string]any{
			"sessionId": "sess-perm-2",
			"toolCall": map[string]any{
				"toolCallId": "call_3",
				"title":      "Run tool 2",
			},
			"options": []map[string]any{
				{
					"optionId": "opt_token_allow",
					"name":     "Allow this once",
					"kind":     "",
				},
			},
		},
	}
	data2, _ := json.Marshal(req2)
	_, _ = fmt.Fprintf(harness.inWriter, "%s\n", data2)

	resp2, _ := harness.readRequest()
	result2 := resp2["result"].(map[string]any)
	outcome2 := result2["outcome"].(map[string]any)
	if outcome2["outcome"] != "selected" || outcome2["optionId"] != "opt_token_allow" {
		t.Errorf("expected opt_token_allow selected, got %v", outcome2)
	}
}

func TestClient_Permission_DecodeError(t *testing.T) {
	client, harness, cleanup := newPipeMockHarness(t)
	defer cleanup()

	var warnings []string
	var warningsMu sync.Mutex
	callbacks := TurnCallbacks{
		OnWarning: func(w string) error {
			warningsMu.Lock()
			warnings = append(warnings, w)
			warningsMu.Unlock()
			return nil
		},
	}

	// Set active turn with callbacks
	client.activeTurnMu.Lock()
	client.activeTurn = &activeTurn{
		sessionID: "sess-err",
		callbacks: callbacks,
	}
	client.activeTurnMu.Unlock()

	// Send request with malformed params (options is string instead of array)
	req := map[string]any{
		"jsonrpc": "2.0",
		"id":      103,
		"method":  "session/request_permission",
		"params": map[string]any{
			"sessionId": "sess-err",
			"options":   "not-an-array",
		},
	}
	data, _ := json.Marshal(req)
	_, _ = fmt.Fprintf(harness.inWriter, "%s\n", data)

	resp, id := harness.readRequest()
	if id != 103 {
		t.Fatalf("expected id 103, got %d", id)
	}
	errObj, ok := resp["error"].(map[string]any)
	if !ok {
		t.Fatalf("expected error object in response, got %v", resp)
	}
	code, _ := errObj["code"].(float64)
	if int(code) != CodeInvalidParams {
		t.Errorf("expected error code %d, got %v", CodeInvalidParams, code)
	}

	warningsMu.Lock()
	defer warningsMu.Unlock()
	for _, w := range warnings {
		if strings.Contains(w, "auto-approved: ") || strings.Contains(w, "auto-denied: ") {
			t.Errorf("unexpected auto-approval/denial warning on decode failure: %q", w)
		}
	}
}

func TestClient_Prompt_ResponseDecodeError(t *testing.T) {
	client, harness, cleanup := newPipeMockHarness(t)
	defer cleanup()

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, id := harness.readRequest()
		// Respond with malformed result (not an object matching promptResponse)
		resp := map[string]any{
			"jsonrpc": "2.0",
			"id":      id,
			"result":  "this-is-not-a-valid-json-object-for-prompt-response",
		}
		data, _ := json.Marshal(resp)
		_, _ = fmt.Fprintf(harness.inWriter, "%s\n", data)
	}()

	_, err := client.Prompt(context.Background(), "sess-decode-err", "test prompt", TurnCallbacks{})
	<-done
	if err == nil {
		t.Fatalf("expected Prompt to fail on malformed response, got nil")
	}
	if !strings.Contains(err.Error(), "decoding session/prompt response") {
		t.Errorf("expected error message to mention decoding session/prompt response, got: %v", err)
	}
}

func TestClient_ToolCallEventsAndFlushOrder(t *testing.T) {
	client, harness, cleanup := newPipeMockHarness(t)
	defer cleanup()

	var events []string
	var mu sync.Mutex
	record := func(ev string) {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, ev)
	}

	callbacks := TurnCallbacks{
		OnChunk: func(text string) error {
			record("chunk:" + text)
			return nil
		},
		OnToolCall: func(call *agentv1.ToolCall) error {
			record(fmt.Sprintf("tool_call:%s:%s:%s", call.CallId, call.ToolName, call.ArgsSummary))
			return nil
		},
		OnToolCallUpdate: func(update *agentv1.ToolCallUpdate) error {
			record(fmt.Sprintf("tool_call_update:%s:%s:%s", update.CallId, update.ToolName, update.Status))
			return nil
		},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, id := harness.readRequest()

		// 1. Buffered text chunk before tool call
		harness.sendChunk("sess-tc", "pre-tool text")

		// 2. Tool call arrives (must flush "pre-tool text" first!)
		harness.sendUpdate("sess-tc", map[string]any{
			"sessionUpdate": "tool_call",
			"toolCallId":    "call-abc",
			"toolName":      "bash",
			"rawInput":      map[string]any{"command": "echo 123"},
			"status":        "in_progress",
		})

		// 3. Tool call update arrives
		harness.sendUpdate("sess-tc", map[string]any{
			"sessionUpdate": "tool_call_update",
			"toolCallId":    "call-abc",
			"toolName":      "bash",
			"status":        "completed",
			"rawOutput":     "123\n",
		})

		// 4. Post-tool text chunk
		harness.sendChunk("sess-tc", "post-tool text")

		harness.sendPromptResponse(id, "end_turn")
	}()

	res, err := client.Prompt(context.Background(), "sess-tc", "test prompt", callbacks)
	<-done
	if err != nil {
		t.Fatalf("Prompt failed: %v", err)
	}
	if res.StopReason != "end_turn" {
		t.Errorf("expected end_turn, got: %s", res.StopReason)
	}

	mu.Lock()
	defer mu.Unlock()
	wantEvents := []string{
		"chunk:pre-tool text",
		"tool_call:call-abc:bash:command=echo 123",
		"tool_call_update:call-abc:bash:completed",
		"chunk:\n\npost-tool text",
	}
	if len(events) != len(wantEvents) {
		t.Fatalf("got events %v, want %v", events, wantEvents)
	}
	for i, want := range wantEvents {
		if events[i] != want {
			t.Errorf("event[%d] = %q, want %q", i, events[i], want)
		}
	}
}

// splitForTest partitions s into chunks of the given lengths (skipping
// non-positive lengths).
func splitForTest(s string, lengths []int) []string {
	var out []string
	pos := 0
	for _, n := range lengths {
		if n <= 0 {
			continue
		}
		if pos >= len(s) {
			break
		}
		end := pos + n
		if end > len(s) {
			end = len(s)
		}
		out = append(out, s[pos:end])
		pos = end
	}
	if pos < len(s) {
		out = append(out, s[pos:])
	}
	return out
}
