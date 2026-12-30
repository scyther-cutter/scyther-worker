package app

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("connection dropped") }

func writeFrames(t *testing.T, dir string, sizes ...int) []string {
	t.Helper()
	var paths []string
	for i, size := range sizes {
		p := filepath.Join(dir, "frame_"+string(rune('a'+i))+".jpg")
		if err := os.WriteFile(p, make([]byte, size), 0o600); err != nil {
			t.Fatal(err)
		}
		paths = append(paths, p)
	}
	return paths
}

// zip.Writer buffers: varying the size makes the failure surface at different points in the code.
func TestWriteZipPropagatesWriterFailures(t *testing.T) {
	for size := 0; size <= 9000; size += 7 {
		frames := writeFrames(t, t.TempDir(), size, size)
		if err := writeZip(failingWriter{}, frames); err == nil {
			t.Fatalf("frames of %d bytes: expected a writer error", size)
		}
	}
}

func TestWriteZipFailsWhenFrameIsMissing(t *testing.T) {
	err := writeZip(&discard{}, []string{filepath.Join(t.TempDir(), "frame_00001.jpg")})
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected ErrNotExist, got %v", err)
	}
}

func TestWriteZipFailsWhenFrameCannotBeDeleted(t *testing.T) {
	dir := t.TempDir()
	frames := writeFrames(t, dir, 10)
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	if err := writeZip(&discard{}, frames); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("expected ErrPermission, got %v", err)
	}
}

type discard struct{}

func (*discard) Write(p []byte) (int, error) { return len(p), nil }
