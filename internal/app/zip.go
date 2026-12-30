package app

import (
	"archive/zip"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/scyther-cutter/scyther-worker/internal/ports"
)

func uploadZip(ctx context.Context, storage ports.Storage, key string, frames []string) (int64, error) {
	pr, pw := io.Pipe()
	errc := make(chan error, 1)

	go func() {
		err := writeZip(pw, frames)
		pw.CloseWithError(err)
		errc <- err
	}()

	written, uploadErr := storage.UploadStream(ctx, key, pr)
	// Unblocks the goroutine if the upload stopped midway.
	pr.Close()
	zipErr := <-errc // waits for the goroutine before removing the directory

	if err := errors.Join(uploadErr, zipErr); err != nil {
		return 0, err
	}
	return written, nil
}

func writeZip(w io.Writer, frames []string) error {
	zw := zip.NewWriter(w)
	for _, path := range frames {
		if err := addFrame(zw, path); err != nil {
			return err
		}
		if err := os.Remove(path); err != nil {
			return err
		}
	}
	return zw.Close()
}

func addFrame(zw *zip.Writer, path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	entry, err := zw.CreateHeader(&zip.FileHeader{
		Name:     filepath.Base(path),
		Method:   zip.Store,
		Modified: time.Now(),
	})
	if err != nil {
		return err
	}
	_, err = io.Copy(entry, f)
	return err
}
