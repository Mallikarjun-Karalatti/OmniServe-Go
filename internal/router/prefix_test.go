package router

import (
	"strings"
	"testing"
	"unicode/utf8"

	"omniserve/internal/scheduler"
)

func TestExtractPrefixPriorityAndFallbacks(t *testing.T) {
	// System role takes priority (case-insensitive) and is trimmed.
	msgs := []scheduler.ChatMessage{
		{Role: "user", Content: "hello"},
		{Role: "SYSTEM", Content: "  You are helpful.  "},
	}
	if got := ExtractPrefix(msgs, "ignored raw"); got != "You are helpful." {
		t.Fatalf("expected trimmed system prompt, got %q", got)
	}

	// Blank system content falls back to first message content.
	msgsBlankSys := []scheduler.ChatMessage{
		{Role: "user", Content: "  first message  "},
		{Role: "system", Content: "   "},
	}
	if got := ExtractPrefix(msgsBlankSys, "ignored raw"); got != "first message" {
		t.Fatalf("expected first message fallback, got %q", got)
	}

	// Empty messages fall back to raw prompt.
	if got := ExtractPrefix(nil, "  raw prompt  "); got != "raw prompt" {
		t.Fatalf("expected trimmed raw prompt, got %q", got)
	}

	// Empty inputs yield "" and hash 0.
	prefix, hash := ExtractAndHash(nil, "   ")
	if prefix != "" || hash != 0 {
		t.Fatalf("expected empty prefix and hash 0, got prefix=%q hash=%d", prefix, hash)
	}
}

func TestExtractPrefixUTF8BoundaryAndASCII(t *testing.T) {
	// Exact 256-byte cap preserved for ASCII.
	ascii := strings.Repeat("a", 300)
	gotASCII := ExtractPrefix(nil, ascii)
	if len(gotASCII) != maxPrefixBytes {
		t.Fatalf("expected ASCII prefix len=%d, got %d", maxPrefixBytes, len(gotASCII))
	}

	// 255 ASCII bytes + multi-byte 4-byte emoji: must NOT split the rune at byte 256.
	straddling := strings.Repeat("a", 255) + "🚀tail"
	gotRaw := ExtractPrefix(nil, straddling)
	if !utf8.ValidString(gotRaw) {
		t.Fatalf("raw prompt prefix split UTF-8 rune: %q", gotRaw)
	}
	if len(gotRaw) != 255 {
		t.Fatalf("expected truncated len=255 before emoji, got %d", len(gotRaw))
	}

	gotMsg := ExtractPrefix([]scheduler.ChatMessage{{Role: "user", Content: straddling}}, "")
	if !utf8.ValidString(gotMsg) || len(gotMsg) != 255 {
		t.Fatalf("message prefix expected valid UTF-8 len=255, got valid=%v len=%d", utf8.ValidString(gotMsg), len(gotMsg))
	}

	// Multi-byte CJK runes (3 bytes each): 256 / 3 = 85 runes = 255 bytes.
	cjk := strings.Repeat("中", 100)
	gotCJK := ExtractPrefix(nil, cjk)
	if !utf8.ValidString(gotCJK) || len(gotCJK) != 255 {
		t.Fatalf("CJK prefix expected valid UTF-8 len=255, got valid=%v len=%d", utf8.ValidString(gotCJK), len(gotCJK))
	}
}

func TestHashPrefixDeterminismAndParity(t *testing.T) {
	h1 := HashPrefix("system prompt")
	h2 := HashPrefix("system prompt")
	if h1 == 0 || h1 != h2 {
		t.Fatalf("expected non-zero deterministic hash, got %d vs %d", h1, h2)
	}
	p, h3 := ExtractAndHash(nil, "system prompt")
	if p != "system prompt" || h3 != h1 {
		t.Fatalf("ExtractAndHash mismatch: (%q,%d) vs (%q,%d)", p, h3, "system prompt", h1)
	}
}
