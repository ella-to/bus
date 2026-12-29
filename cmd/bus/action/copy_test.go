package action

import (
	"bytes"
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"ella.to/bus"
)

// Regression: copy never saved what it appended, so the destination stayed
// empty.
func TestCopyCommand(t *testing.T) {
	dir := t.TempDir()

	handler, err := bus.CreateHandler(dir, []string{"src"}, "secret", 16, nil)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	client := bus.NewClient(server.URL)
	for _, data := range []string{"one", "two", "three"} {
		if err := client.Put(t.Context(), bus.WithSubject("src.a"), bus.WithData(data)).Error(); err != nil {
			t.Fatal(err)
		}
	}
	server.Close()
	handler.Close()

	run := func(args ...string) string {
		t.Helper()
		cmd := CopyCommand()
		if args[0] == "debug" {
			cmd = DebugCommand()
		}
		var out bytes.Buffer
		cmd.Writer = &out
		if err := cmd.Run(context.Background(), append(args, "--dir", dir)); err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		return out.String()
	}

	run("copy", "--src", "src", "--src-secret-key", "secret", "--src-block-size", "16",
		"--dst", "dst", "--dst-secret-key", "other", "--dst-block-size", "32")

	out := run("debug", "--namespace", "dst", "--secret-key", "other", "--block-size", "32")
	for _, want := range []string{`"one"`, `"two"`, `"three"`, "total events:\t3\n"} {
		if !strings.Contains(out, want) {
			t.Errorf("destination is missing %s:\n%s", want, out)
		}
	}
}
