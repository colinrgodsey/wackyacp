package acp

import (
	"encoding/json"
	"fmt"
)

// JSON-RPC 2.0 wire types, shared by the client face (this package) and the
// agent server face (internal/serve). ID and Params are RawMessage so ids and
// params round-trip byte-exact: no float64 drift for numeric ids, no key
// re-ordering for params.
type RPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type RPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

// RPCError represents a standard JSON-RPC 2.0 error object.
type RPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *RPCError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("[%d] %s", e.Code, e.Message)
}

// ConfigOptionError is returned when the harness rejects a session/set_config_option call. Code
// is the JSON-RPC error code from the harness (-32602 invalid params for an unknown model or
// unsupported config id); Message is the harness's explanation. It unwraps to ErrTurnFailed so
// existing errors.Is checks against the sentinel keep working.
type ConfigOptionError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *ConfigOptionError) Error() string {
	return fmt.Sprintf("%s: [%d] %s", MethodSessionSetConfigOption, e.Code, e.Message)
}

func (e *ConfigOptionError) Unwrap() error {
	return ErrTurnFailed
}

// AgentCapabilities mirrors ACP initialization response capabilities.
type AgentCapabilities struct {
	LoadSession         bool                `json:"loadSession"`
	SessionCapabilities SessionCapabilities `json:"sessionCapabilities"`
}

// SessionCapabilities defines advertised session methods.
type SessionCapabilities struct {
	Resume any `json:"resume,omitempty"`
	List   any `json:"list,omitempty"`
	Fork   any `json:"fork,omitempty"`
	Close  any `json:"close,omitempty"`
}

// InitializeResult represents the result of the ACP initialize handshake.
type InitializeResult struct {
	ProtocolVersion   int               `json:"protocolVersion"`
	AgentCapabilities AgentCapabilities `json:"agentCapabilities"`
	AgentInfo         map[string]any    `json:"agentInfo,omitempty"`
}

// NewSessionResult represents the result of a session/new request.
type NewSessionResult struct {
	SessionID     string          `json:"sessionId"`
	ConfigOptions json.RawMessage `json:"configOptions,omitempty"`
	Meta          map[string]any  `json:"_meta,omitempty"`
}

// ResumeSessionResult represents the result of a session/resume request.
type ResumeSessionResult struct {
	ConfigOptions json.RawMessage `json:"configOptions,omitempty"`
	Modes         map[string]any  `json:"modes,omitempty"`
	Meta          map[string]any  `json:"_meta,omitempty"`
}

// LoadSessionResult represents the result of a session/load request.
type LoadSessionResult struct {
	ConfigOptions json.RawMessage `json:"configOptions,omitempty"`
	Modes         map[string]any  `json:"modes,omitempty"`
	Meta          map[string]any  `json:"_meta,omitempty"`
}

// PromptResult represents the completion of a prompt turn.
type PromptResult struct {
	StopReason string
	Usage      UsageMetrics
}

type promptResponse struct {
	StopReason string `json:"stopReason"`
	Usage      *struct {
		InputTokens  int64 `json:"inputTokens"`
		OutputTokens int64 `json:"outputTokens"`
		TotalTokens  int64 `json:"totalTokens"`
	} `json:"usage"`
}

// UsageMetrics holds accumulated token usage.
type UsageMetrics struct {
	PromptTokens     int64
	CompletionTokens int64
	TotalTokens      int64
	Backend          string
}

// PermissionRequestParams represents an incoming session/request_permission call from harness.
type PermissionRequestParams struct {
	SessionID string             `json:"sessionId"`
	ToolCall  ToolCallInfo       `json:"toolCall"`
	Options   []PermissionOption `json:"options"`
}

// ToolCallInfo decodes the toolCall object carried in an incoming
// session/request_permission call. Spec fields (ACP v1 ToolCall, camelCase):
// toolCallId, title, name, kind, rawInput. The harness-dialect aliases
// (toolName, input, args, arguments) are sent by claude-acp and the agy harness
// builds instead of rawInput; they must stay decodable, so they are kept as
// wire-compatible fallbacks - dropping one is a bridge break, not a cleanup.
type ToolCallInfo struct {
	ToolCallID string          `json:"toolCallId"`
	ToolName   string          `json:"toolName,omitempty"`
	Name       string          `json:"name,omitempty"`
	Title      string          `json:"title,omitempty"`
	Kind       string          `json:"kind,omitempty"`
	RawInput   json.RawMessage `json:"rawInput,omitempty"`
	Input      json.RawMessage `json:"input,omitempty"`
	Args       json.RawMessage `json:"args,omitempty"`
	Arguments  json.RawMessage `json:"arguments,omitempty"`
}

// inputPayload resolves the tool input across the spec and dialect field
// names. Precedence is the contract: rawInput (spec) > input > args >
// arguments; the first non-empty wins. Pinned by
// TestToolCallInfo_InputPayloadPrecedence.
func (t *ToolCallInfo) inputPayload() json.RawMessage {
	if len(t.RawInput) > 0 {
		return t.RawInput
	}
	if len(t.Input) > 0 {
		return t.Input
	}
	if len(t.Args) > 0 {
		return t.Args
	}
	if len(t.Arguments) > 0 {
		return t.Arguments
	}
	return nil
}

type PermissionOption struct {
	OptionID string `json:"optionId"`
	Name     string `json:"name"`
	Kind     string `json:"kind"`
}
