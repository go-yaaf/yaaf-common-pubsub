package gpubsub

import (
	"strings"
	"testing"
)

// TestValidateResourceName verifies that valid Pub/Sub ids are accepted and, critically, that
// path-injection / traversal attempts and other malformed ids are rejected before they can be
// interpolated into a fully qualified resource name.
func TestValidateResourceName(t *testing.T) {
	valid := []string{
		"abc",                    // minimum length (3)
		"status",                 // typical topic
		"my-topic",               // dash
		"topic_1",                // underscore + digit
		"a.b.c",                  // periods
		"order~1",                // tilde
		"a+b",                    // plus
		"a%20b",                  // percent
		"my-google-feed",         // contains but does not start with "goog"
		strings.Repeat("a", 255), // maximum length (255)
	}
	for _, name := range valid {
		if err := validateResourceName("topic", name); err != nil {
			t.Errorf("expected %q (len=%d) to be valid, got error: %v", name, len(name), err)
		}
	}

	invalid := []string{
		"",                       // empty
		"ab",                     // too short
		strings.Repeat("a", 256), // too long (256)
		"1abc",                   // must start with a letter
		"-abc",                   // must start with a letter
		"a b",                    // space not allowed
		"a/b",                    // slash: path injection
		"../other",               // path traversal
		"projects/p/topics/x",    // fully-qualified name injection
		"goog",                   // reserved prefix
		"goog-secret",            // reserved prefix
		"GOOG-secret",            // reserved prefix (case-insensitive)
		"GoOg123",                // reserved prefix (mixed case)
		"topic\nname",            // control character
		"tab\tname",              // control character
	}
	for _, name := range invalid {
		if err := validateResourceName("topic", name); err == nil {
			t.Errorf("expected %q (len=%d) to be rejected, but it passed validation", name, len(name))
		}
	}
}

// TestValidateProjectID verifies that valid GCP and emulator project IDs are accepted while
// empty, traversal, path-injection, port, and malformed values are rejected.
func TestValidateProjectID(t *testing.T) {
	valid := []string{
		"a",
		"my-project",
		"pulseiot",
		"project_1.test",
		"123456",
		strings.Repeat("p", 128),
	}
	for _, id := range valid {
		if err := validateProjectID(id); err != nil {
			t.Errorf("expected project ID %q (len=%d) to be valid, got error: %v", id, len(id), err)
		}
	}

	invalid := []string{
		"",
		"-leading-dash",
		".leading-dot",
		"proj..ect",
		"proj/other",
		"proj\\other",
		"proj:8080",
		"proj name",
		"proj\nname",
		strings.Repeat("p", 129),
	}
	for _, id := range invalid {
		if err := validateProjectID(id); err == nil {
			t.Errorf("expected project ID %q (len=%d) to be rejected, but it passed validation", id, len(id))
		}
	}
}
