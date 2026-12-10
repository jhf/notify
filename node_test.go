// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

//go:build !windows

package notify

import (
	"os"
	"path/filepath"
	"sort"
	"testing"
)

// AddDir takes entry types from the directory listing. A directory that can
// be listed but not searched (mode 0600) has children that cannot be stat'ed;
// the walk must still list it, descend only into real directories (not the
// symlink a/link), and skip what doNotWatch excludes (e).
func TestAddDirUsesListingTypes(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses directory permissions")
	}
	base := t.TempDir()
	for _, d := range []string{"a/b", "c", "e", "locked"} {
		if err := os.MkdirAll(filepath.Join(base, d), 0755); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{"a/f1", "a/b/f2", "locked/f3"} {
		if err := os.WriteFile(filepath.Join(base, f), nil, 0644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(filepath.Join(base, "c"), filepath.Join(base, "a", "link")); err != nil {
		t.Fatal(err)
	}
	locked := filepath.Join(base, "locked")
	if err := os.Chmod(locked, 0600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(locked, 0755) })

	var visited []string
	r := root{nd: newnode("")}
	err := r.AddDir(base, func(nd node) error {
		rel, err := filepath.Rel(base, nd.Name)
		if err != nil {
			return err
		}
		visited = append(visited, filepath.ToSlash(rel))
		return nil
	}, func(name string) bool { return name == filepath.Join(base, "e") })
	if err != nil {
		t.Fatalf("AddDir: %v", err)
	}
	sort.Strings(visited)
	want := []string{".", "a", "a/b", "c", "locked"}
	if len(visited) != len(want) {
		t.Fatalf("visited %v, want %v", visited, want)
	}
	for i := range want {
		if visited[i] != want[i] {
			t.Fatalf("visited %v, want %v", visited, want)
		}
	}
}
