package storage

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestKeysCannotEscapeTheRoot(t *testing.T) {
	st, _ := NewLocal(t.TempDir())
	for _, key := range []string{"../x", "a/../../x", "..", ".", ""} {
		if _, err := st.Path(key); err == nil {
			t.Errorf("key %q accepted", key)
		}
	}
	if _, err := st.Path("sources/a/b.mp4"); err != nil {
		t.Fatal(err)
	}
}

func TestCancelledUploadLeavesNothingBehind(t *testing.T) {
	root := t.TempDir()
	st, _ := NewLocal(root)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := st.Put(ctx, "sources/a.mp4", strings.NewReader("data")); err == nil {
		t.Fatal("upload with cancelled context succeeded")
	}
	var files []string
	_ = filepath.WalkDir(root, func(p string, d os.DirEntry, _ error) error {
		if !d.IsDir() {
			files = append(files, p)
		}
		return nil
	})
	if len(files) != 0 {
		t.Fatalf("partial files left: %v", files)
	}
}

func TestPutThenSize(t *testing.T) {
	st, _ := NewLocal(t.TempDir())
	n, err := st.Put(context.Background(), "x/y.bin", strings.NewReader("hello"))
	if err != nil || n != 5 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if s, _ := st.Size("x/y.bin"); s != 5 {
		t.Fatalf("size %d", s)
	}
	if s, _ := st.Size("x"); s != 5 {
		t.Fatalf("dir size %d", s)
	}
}
