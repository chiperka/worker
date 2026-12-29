package docker

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/errdefs"
)

func tarWith(name, content string) io.ReadCloser {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(content)), Typeflag: tar.TypeReg})
	tw.Write([]byte(content))
	tw.Close()
	return io.NopCloser(&buf)
}

func TestCopyOutFile(t *testing.T) {
	const binary = "%PDF\xff\xfe\x00"
	tests := []struct {
		name  string
		errs  []error // returned before the file is served
		want  string
		found bool
		fails bool
	}{
		{name: "served", want: binary, found: true},
		{name: "retries a Docker error", errs: []error{errors.New("Error response from daemon: device or resource busy")}, want: binary, found: true},
		{name: "a missing file is no error", errs: []error{errdefs.NotFound(errors.New("Could not find the file"))}},
		{name: "a lasting error is reported", errs: []error{errors.New("busy"), errors.New("busy"), errors.New("busy")}, fails: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			api := &MockDockerAPI{CopyFromContainerFn: func(context.Context, string, string) (io.ReadCloser, container.PathStat, error) {
				calls++
				if calls <= len(tt.errs) {
					return nil, container.PathStat{}, tt.errs[calls-1]
				}
				return tarWith("body", binary), container.PathStat{}, nil
			}}
			m, err := NewManagerWithClient(api, nil, "test")
			if err != nil {
				t.Fatal(err)
			}
			data, found, err := m.copyOutFile(context.Background(), "c1", "/tmp/body")
			if (err != nil) != tt.fails || found != tt.found || string(data) != tt.want {
				t.Fatalf("got %q found=%v err=%v", data, found, err)
			}
		})
	}
}
