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

package gdrive

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWriteJSONFile(t *testing.T) {
	tests := []struct {
		name     string
		dir      func(t *testing.T) string
		data     any
		wantJSON string
		wantErr  string
	}{
		{
			name:     "writes indented JSON readable only by the owner",
			dir:      func(t *testing.T) string { return t.TempDir() },
			data:     []string{"file-1"},
			wantJSON: "[\n  \"file-1\"\n]",
		},
		{
			name:    "a value JSON cannot encode is an error",
			dir:     func(t *testing.T) string { return t.TempDir() },
			data:    make(chan int),
			wantErr: "failed to marshal JSON",
		},
		{
			name:    "a missing directory is an error",
			dir:     func(t *testing.T) string { return filepath.Join(t.TempDir(), "missing") },
			data:    []string{"file-1"},
			wantErr: "no such file or directory",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(tt.dir(t), "failed_file_ids.json")

			err := writeJSONFile(path, tt.data)

			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("writeJSONFile() error = %v, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("writeJSONFile() unexpected error: %v", err)
			}
			got, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading written file: %v", err)
			}
			if string(got) != tt.wantJSON {
				t.Errorf("file contents = %q, want %q", got, tt.wantJSON)
			}
			info, err := os.Stat(path)
			if err != nil {
				t.Fatalf("stat written file: %v", err)
			}
			if perm := info.Mode().Perm(); perm != 0o600 {
				t.Errorf("file mode = %o, want 600", perm)
			}
		})
	}
}
