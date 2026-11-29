package s3_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/scyther-cutter/scyther-worker/internal/adapters/s3"
	"github.com/scyther-cutter/scyther-worker/internal/ports"
	"github.com/scyther-cutter/scyther-worker/internal/testutil"
)

func startStorage(t *testing.T) *s3.Storage {
	t.Helper()
	storage, err := s3.New(context.Background(), testutil.StartS3(t))
	if err != nil {
		t.Fatal(err)
	}
	return storage
}

func TestStorageAgainstRustFS(t *testing.T) {
	storage := startStorage(t)
	ctx := context.Background()

	t.Run("Head de objeto inexistente dá ErrNotFound", func(t *testing.T) {
		_, err := storage.Head(ctx, "uploads/nao/existe/source")
		if !errors.Is(err, ports.ErrNotFound) {
			t.Fatalf("esperava ErrNotFound, veio %v", err)
		}
	})

	t.Run("Download de objeto inexistente dá ErrNotFound", func(t *testing.T) {
		err := storage.Download(ctx, "uploads/nao/existe/source", filepath.Join(t.TempDir(), "x"))
		if !errors.Is(err, ports.ErrNotFound) {
			t.Fatalf("esperava ErrNotFound, veio %v", err)
		}
	})

	t.Run("Put, Head e Download", func(t *testing.T) {
		key := "uploads/u/v/source"
		if err := storage.Put(ctx, key, strings.NewReader("conteudo do video")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		size, err := storage.Head(ctx, key)
		if err != nil || size != 17 {
			t.Fatalf("Head = %d, %v; want 17", size, err)
		}
		dst := filepath.Join(t.TempDir(), "source")
		if err := storage.Download(ctx, key, dst); err != nil {
			t.Fatalf("Download: %v", err)
		}
		if b, _ := os.ReadFile(dst); string(b) != "conteudo do video" {
			t.Fatalf("conteúdo baixado = %q", b)
		}
	})

	t.Run("Download para destino inválido falha", func(t *testing.T) {
		key := "uploads/u/v2/source"
		if err := storage.Put(ctx, key, strings.NewReader("abc")); err != nil {
			t.Fatal(err)
		}
		if err := storage.Download(ctx, key, filepath.Join(t.TempDir(), "nao", "existe")); err == nil {
			t.Error("criar arquivo em diretório inexistente deve falhar")
		}
		// /dev/full aceita abrir, mas toda escrita falha com "disco cheio".
		if err := storage.Download(ctx, key, "/dev/full"); err == nil {
			t.Error("disco cheio durante o download deve falhar")
		}
	})

	t.Run("leitor que falha no upload vira erro", func(t *testing.T) {
		if _, err := storage.UploadStream(ctx, "outputs/u/v/frames.zip", failingReader{}); err == nil {
			t.Error("UploadStream deve propagar o erro do leitor")
		}
		err := storage.Put(ctx, "outputs/u/v/thumb.jpg", failingReader{})
		if err == nil || errors.Is(err, ports.ErrNotFound) {
			t.Errorf("Put deve propagar o erro do leitor, veio %v", err)
		}
	})

	t.Run("UploadStream em várias partes", func(t *testing.T) {
		data := make([]byte, 12<<20)
		_, _ = rand.Read(data)
		key := "outputs/u/v/frames.zip"

		// io.MultiReader "esconde" o tamanho do bytes.Reader, como um io.Pipe faria.
		written, err := storage.UploadStream(ctx, key, io.MultiReader(bytes.NewReader(data)))
		if err != nil {
			t.Fatalf("UploadStream: %v", err)
		}
		if written != int64(len(data)) {
			t.Fatalf("written = %d, want %d", written, len(data))
		}
		size, err := storage.Head(ctx, key)
		if err != nil || size != int64(len(data)) {
			t.Fatal(fmt.Errorf("Head = %d, %v", size, err))
		}
	})
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("disco falhou") }

func TestNewFailsWithMissingAWSProfile(t *testing.T) {
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "config"))
	t.Setenv("AWS_PROFILE", "perfil-que-nao-existe")
	if _, err := s3.New(context.Background(), s3.Config{Region: "us-east-1", Bucket: "b"}); err == nil {
		t.Fatal("esperava erro de configuração")
	}
}
