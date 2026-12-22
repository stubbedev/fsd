package fsd

import "testing"

func TestRelUnder(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		root    string
		path    string
		wantRel string
		wantOK  bool
	}{
		{name: "same", root: "/a/b", path: "/a/b", wantOK: true},
		{name: "child", root: "/a/b", path: "/a/b/c", wantRel: "c", wantOK: true},
		{name: "deep", root: "/a/b", path: "/a/b/c/d", wantRel: "c/d", wantOK: true},
		{name: "sibling prefix", root: "/a/b", path: "/a/bc", wantOK: false},
		{name: "parent", root: "/a/b", path: "/a", wantOK: false},
		{name: "filesystem root", root: "/", path: "/a/b", wantRel: "a/b", wantOK: true},
		{name: "trailing separator root", root: "C:/", path: "C:/x", wantRel: "x", wantOK: true},
		{name: "unrelated", root: "/x", path: "/a/b", wantOK: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rel, ok := relUnder(tc.root, tc.path, '/')
			if rel != tc.wantRel || ok != tc.wantOK {
				t.Fatalf("relUnder(%q, %q) = (%q, %v), want (%q, %v)", tc.root, tc.path, rel, ok, tc.wantRel, tc.wantOK)
			}
		})
	}
}

func TestJoinPath(t *testing.T) {
	t.Parallel()
	sep := string(pathSep)
	tests := []struct {
		name string
		dir  string
		base string
		want string
	}{
		{name: "child", dir: sep + "a", base: "b", want: sep + "a" + sep + "b"},
		{name: "child of the filesystem root", dir: sep, base: "b", want: sep + "b"},
		{name: "no name", dir: sep + "a", base: "", want: sep + "a"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := joinPath(tc.dir, tc.base); got != tc.want {
				t.Fatalf("joinPath(%q, %q) = %q, want %q", tc.dir, tc.base, got, tc.want)
			}
		})
	}
}
