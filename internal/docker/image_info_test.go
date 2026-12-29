package docker

import (
	"context"
	"errors"
	"testing"

	"github.com/docker/docker/api/types"
)

func TestImageInfo(t *testing.T) {
	api := &MockDockerAPI{ImageInspectFn: func(_ context.Context, image string) (types.ImageInspect, []byte, error) {
		if image == "gone:1" {
			return types.ImageInspect{}, nil, errors.New("no such image")
		}
		return types.ImageInspect{ID: "sha256:1", Os: "linux", Architecture: "amd64", Size: 42,
			RepoDigests: []string{"other/web@sha256:aaa", "reg.io:5000/a/web@sha256:bbb"},
			RootFS:      types.RootFS{Layers: []string{"1", "2"}}}, nil, nil
	}}
	m, err := NewManagerWithClient(api, nil, "test")
	if err != nil {
		t.Fatal(err)
	}
	if got := m.imageInfo(context.Background(), "gone:1"); got != nil {
		t.Fatalf("missing image: %+v", got)
	}
	got := m.imageInfo(context.Background(), "reg.io:5000/a/web:v1")
	if got == nil || got.Digest != "sha256:bbb" || got.Platform != "linux/amd64" || got.Size != 42 || got.Layers != 2 {
		t.Fatalf("got %+v", got)
	}
}
