//go:build !unix

package transport

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func ensureExistingRoot(absRoot string, perm os.FileMode) error {
	fi, err := os.Lstat(absRoot)
	if err != nil {
		if os.IsNotExist(err) {
			return os.MkdirAll(absRoot, perm)
		}
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("symlink in state path: %q", absRoot)
	}
	if !fi.IsDir() {
		return fmt.Errorf("not a directory: %q", absRoot)
	}
	return nil
}

// EnsureTree creates root/rel as a directory tree. Existing components must be real directories; symlinks are rejected.
func EnsureTree(root, rel string) (string, error) {
	rel = filepath.ToSlash(rel)
	if rel == "" || rel == "." {
		abs, err := filepath.Abs(root)
		if err != nil {
			return "", err
		}
		return abs, nil
	}
	full, err := SafeJoin(root, rel)
	if err != nil {
		return "", err
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	if r, err := filepath.EvalSymlinks(absRoot); err == nil {
		absRoot = r
	}
	if err := ensureExistingRoot(absRoot, 0o755); err != nil {
		return "", err
	}
	cleaned := filepath.Clean(filepath.FromSlash(rel))
	cur := absRoot
	for _, p := range strings.Split(cleaned, string(filepath.Separator)) {
		if p == "" || p == "." {
			continue
		}
		next := filepath.Join(cur, p)
		fi, err := os.Lstat(next)
		if err != nil {
			if os.IsNotExist(err) {
				if err := os.Mkdir(next, 0o755); err != nil {
					return "", err
				}
				cur = next
				continue
			}
			return "", err
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("symlink in state path: %q", rel)
		}
		if !fi.IsDir() {
			return "", fmt.Errorf("not a directory: %q", next)
		}
		cur = next
	}
	return full, nil
}

// WriteFile creates or replaces root/rel with data.
func WriteFile(root, rel string, data []byte, perm os.FileMode) error {
	if _, err := Confine(root, rel); err != nil {
		if _, err2 := SafeJoin(root, rel); err2 != nil {
			return err
		}
	}
	p, err := SafeJoin(root, rel)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	return os.WriteFile(p, data, FileModePerm(perm))
}

// WriteFileAppend appends data to root/rel, creating the file when missing.
func WriteFileAppend(root, rel string, data []byte, perm os.FileMode) error {
	f, err := appendConfined(root, rel, perm)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if _, err := f.Write(data); err != nil {
		return err
	}
	return f.Sync()
}

func appendConfined(root, rel string, perm os.FileMode) (*os.File, error) {
	if _, err := Confine(root, rel); err != nil {
		if _, err2 := SafeJoin(root, rel); err2 != nil {
			return nil, err
		}
	}
	p, err := SafeJoin(root, rel)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return nil, err
	}
	return os.OpenFile(p, os.O_WRONLY|os.O_APPEND|os.O_CREATE, FileModePerm(perm))
}

// CreateConfined creates or truncates root/rel for writing.
func CreateConfined(root, rel string, perm os.FileMode) (*os.File, error) {
	if _, err := Confine(root, rel); err != nil {
		if _, err2 := SafeJoin(root, rel); err2 != nil {
			return nil, err
		}
	}
	p, err := SafeJoin(root, rel)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return nil, err
	}
	return os.OpenFile(p, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, FileModePerm(perm))
}

// RenameWithinRoot renames oldAbs to root/dstRel.
func RenameWithinRoot(root, oldAbs, dstRel string) error {
	if err := VerifyUnderRoot(root, oldAbs); err != nil {
		return err
	}
	dstAbs, err := Confine(root, dstRel)
	if err != nil {
		return err
	}
	parent := filepath.Dir(filepath.FromSlash(dstRel))
	if parent != "." {
		if _, err := EnsureTree(root, parent); err != nil {
			return err
		}
	}
	if err := os.Rename(oldAbs, dstAbs); err != nil {
		return err
	}
	fi, err := os.Lstat(dstAbs)
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("destination is a symlink: %q", dstRel)
	}
	return nil
}

// VerifyUnderRoot reports whether absPath resolves under root.
func VerifyUnderRoot(root, absPath string) error {
	absRoot, err := canonicalPath(root)
	if err != nil {
		return err
	}
	resolved, err := canonicalPath(absPath)
	if err != nil {
		return err
	}
	return mustUnder(absRoot, resolved)
}
