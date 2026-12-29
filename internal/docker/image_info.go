package docker

import (
	"context"
	"sort"
	"strings"

	"chiperka-worker/internal/model"
)

// imageInfo describes a local image for the hub, or returns nil: a test does not
// fail because Docker cannot describe its image.
func (m *Manager) imageInfo(ctx context.Context, image string) *model.ImageInfo {
	img, _, err := m.client.ImageInspectWithRaw(ctx, image)
	if err != nil || img.ID == "" {
		return nil
	}
	info := &model.ImageInfo{Size: img.Size, Created: img.Created, Layers: len(img.RootFS.Layers)}
	if img.Os != "" {
		info.Platform = img.Os + "/" + img.Architecture
	}
	// An image can be known under several repositories, each with its own digest.
	repo := repository(image)
	for _, d := range img.RepoDigests {
		name, digest, _ := strings.Cut(d, "@")
		if info.Digest == "" || name == repo {
			info.Digest = digest
		}
	}
	if img.Config != nil {
		info.Entrypoint, info.Command = img.Config.Entrypoint, img.Config.Cmd
		for port := range img.Config.ExposedPorts {
			info.ExposedPorts = append(info.ExposedPorts, string(port))
		}
		sort.Strings(info.ExposedPorts)
	}
	return info
}

// repository returns an image reference without its tag and digest.
func repository(image string) string {
	image, _, _ = strings.Cut(image, "@")
	if i := strings.LastIndex(image, ":"); i > strings.LastIndex(image, "/") {
		image = image[:i]
	}
	return image
}
