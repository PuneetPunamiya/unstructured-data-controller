/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package filestore

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const escapeError = "path escapes from parent"

// onlyEntry fails unless dir holds exactly want, so a stray temporary file shows up.
func onlyEntry(t *testing.T, dir, want string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	assert.Equal(t, []string{want}, names)
}

// openTestRoot opens dir as an os.Root that is closed when the test ends.
func openTestRoot(t *testing.T, dir string) *os.Root {
	t.Helper()
	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, root.Close()) })
	return root
}

// newTestStore returns a FileStore with no S3 client, rooted at a cache
// directory whose parent also holds outside.txt, and the parent's path.
func newTestStore(t *testing.T) (*FileStore, string) {
	t.Helper()
	parent := t.TempDir()
	cacheDir := filepath.Join(parent, "cache")
	require.NoError(t, os.Mkdir(cacheDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(parent, "outside.txt"), []byte("outside"), 0o600))
	return &FileStore{root: cacheDir}, parent
}

func TestWriteFileAtomic(t *testing.T) {
	t.Run("writes the contents readable only by the owner", func(t *testing.T) {
		dir := t.TempDir()

		require.NoError(t, writeFileAtomic(openTestRoot(t, dir), "converted.json", []byte(`{"ok":true}`)))

		path := filepath.Join(dir, "converted.json")
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Equal(t, `{"ok":true}`, string(data))
		info, err := os.Stat(path)
		require.NoError(t, err)
		assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
		onlyEntry(t, dir, "converted.json")
	})

	t.Run("replaces an existing file whole", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "converted.json")
		require.NoError(t, os.WriteFile(path, []byte("an older and much longer body"), 0o600))

		require.NoError(t, writeFileAtomic(openTestRoot(t, dir), "converted.json", []byte("new")))

		data, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.Equal(t, "new", string(data))
		onlyEntry(t, dir, "converted.json")
	})

	t.Run("a missing directory is an error", func(t *testing.T) {
		err := writeFileAtomic(openTestRoot(t, t.TempDir()), filepath.Join("missing", "converted.json"), []byte("x"))
		assert.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("a failed rename leaves no temporary file behind", func(t *testing.T) {
		dir := t.TempDir()
		// A non-empty directory where the file should go makes the rename fail.
		require.NoError(t, os.MkdirAll(filepath.Join(dir, "converted.json", "occupied"), 0o750))

		require.Error(t, writeFileAtomic(openTestRoot(t, dir), "converted.json", []byte("x")))

		onlyEntry(t, dir, "converted.json")
	})

	t.Run("a path outside the root is refused", func(t *testing.T) {
		parent := t.TempDir()
		cacheDir := filepath.Join(parent, "cache")
		require.NoError(t, os.Mkdir(cacheDir, 0o750))

		err := writeFileAtomic(openTestRoot(t, cacheDir), "../converted.json", []byte("x"))

		assert.ErrorContains(t, err, escapeError)
		onlyEntry(t, parent, "cache")
	})
}

func TestFileStoreRefusesPathsOutsideTheCache(t *testing.T) {
	// Each operation fails on the local cache before reaching S3, which these
	// stores do not have.
	operations := []struct {
		name string
		run  func(ctx context.Context, fileStore *FileStore, path string) error
	}{
		{"Store", func(ctx context.Context, fileStore *FileStore, path string) error {
			return fileStore.Store(ctx, path, []byte("overwritten"))
		}},
		{"Retrieve", func(ctx context.Context, fileStore *FileStore, path string) error {
			_, err := fileStore.Retrieve(ctx, path)
			return err
		}},
		{"Exists", func(ctx context.Context, fileStore *FileStore, path string) error {
			_, err := fileStore.Exists(ctx, path)
			return err
		}},
		{"Delete", func(ctx context.Context, fileStore *FileStore, path string) error {
			return fileStore.Delete(ctx, path)
		}},
	}

	for _, operation := range operations {
		t.Run(operation.name, func(t *testing.T) {
			fileStore, parent := newTestStore(t)

			err := operation.run(context.Background(), fileStore, "../outside.txt")

			assert.ErrorContains(t, err, escapeError)
			data, readErr := os.ReadFile(filepath.Join(parent, "outside.txt"))
			require.NoError(t, readErr)
			assert.Equal(t, "outside", string(data))
		})
	}
}

func TestFileStoreReadsFromTheCache(t *testing.T) {
	fileStore, parent := newTestStore(t)
	cachedDir := filepath.Join(fileStore.root, "stages", "convert")
	require.NoError(t, os.MkdirAll(cachedDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(cachedDir, "doc.json"), []byte("cached"), 0o600))
	require.NoError(t, os.Symlink(filepath.Join(parent, "outside.txt"), filepath.Join(fileStore.root, "link.txt")))
	ctx := context.Background()

	tests := []struct {
		name    string
		path    string
		want    string
		wantErr string
	}{
		{name: "a cached file", path: "stages/convert/doc.json", want: "cached"},
		// stages/crawl does not exist, so this only resolves if the path is cleaned lexically.
		{name: "a path whose dot-dot stays inside the cache", path: "stages/crawl/../convert/doc.json", want: "cached"},
		{name: "a symlink that leads out of the cache", path: "link.txt", wantErr: escapeError},
	}

	for _, tt := range tests {
		t.Run("Retrieve "+tt.name, func(t *testing.T) {
			data, err := fileStore.Retrieve(ctx, tt.path)
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(data))
		})

		t.Run("Exists "+tt.name, func(t *testing.T) {
			exists, err := fileStore.Exists(ctx, tt.path)
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.True(t, exists)
		})
	}
}
