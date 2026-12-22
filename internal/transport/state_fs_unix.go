//go:build unix

package transport

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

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
	if err := mkdirTreeAt(absRoot, filepath.Clean(filepath.FromSlash(rel)), 0o755); err != nil {
		return "", err
	}
	return full, nil
}

func mkdirTreeAt(absRoot, rel string, perm os.FileMode) error {
	rootFD, err := unix.Open(absRoot, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(rootFD) }()

	parts := splitRelParts(rel)
	curFD := rootFD
	closeCur := false
	for _, name := range parts {
		fd, err := unix.Openat(curFD, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
		if err != nil {
			switch err {
			case unix.ENOENT:
				if cerr := unix.Mkdirat(curFD, name, uint32(perm&os.ModePerm)); cerr != nil {
					if closeCur {
						_ = unix.Close(curFD)
					}
					return cerr
				}
				fd, err = unix.Openat(curFD, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
				if err != nil {
					if closeCur {
						_ = unix.Close(curFD)
					}
					return err
				}
			case unix.ENOTDIR, unix.ELOOP:
				if closeCur {
					_ = unix.Close(curFD)
				}
				return fmt.Errorf("path component is not a directory: %q", name)
			default:
				if closeCur {
					_ = unix.Close(curFD)
				}
				return err
			}
		}
		if closeCur {
			_ = unix.Close(curFD)
		}
		curFD = fd
		closeCur = true
	}
	if closeCur {
		_ = unix.Close(curFD)
	}
	return nil
}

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

func splitRelParts(rel string) []string {
	var out []string
	for _, p := range strings.Split(rel, string(filepath.Separator)) {
		if p != "" && p != "." {
			out = append(out, p)
		}
	}
	return out
}

// WriteFile creates or replaces root/rel with data. Parent directories must already exist.
func WriteFile(root, rel string, data []byte, perm os.FileMode) error {
	f, err := createConfined(root, rel, perm)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if _, err := f.Write(data); err != nil {
		return err
	}
	return f.Sync()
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

// CreateConfined creates or truncates root/rel for writing with O_NOFOLLOW.
func CreateConfined(root, rel string, perm os.FileMode) (*os.File, error) {
	return createConfined(root, rel, perm)
}

func createConfined(root, rel string, perm os.FileMode) (*os.File, error) {
	if _, err := Confine(root, rel); err != nil {
		if _, err2 := SafeJoin(root, rel); err2 != nil {
			return nil, err
		}
	}
	absRoot, cleaned, err := rootAndRel(root, rel)
	if err != nil {
		return nil, err
	}
	if err := ensureParentTree(absRoot, cleaned); err != nil {
		return nil, err
	}
	return openFinalAt(absRoot, cleaned, unix.O_WRONLY|unix.O_CREAT|unix.O_TRUNC|unix.O_CLOEXEC|unix.O_NOFOLLOW, perm)
}

func appendConfined(root, rel string, perm os.FileMode) (*os.File, error) {
	if _, err := Confine(root, rel); err != nil {
		if _, err2 := SafeJoin(root, rel); err2 != nil {
			return nil, err
		}
	}
	absRoot, cleaned, err := rootAndRel(root, rel)
	if err != nil {
		return nil, err
	}
	if err := ensureParentTree(absRoot, cleaned); err != nil {
		return nil, err
	}
	f, err := openFinalAt(absRoot, cleaned, unix.O_WRONLY|unix.O_APPEND|unix.O_CREAT|unix.O_CLOEXEC|unix.O_NOFOLLOW, perm)
	if err != nil {
		if err == unix.ENOENT || os.IsNotExist(err) {
			return createConfined(root, rel, perm)
		}
		return nil, err
	}
	return f, nil
}

func ensureParentTree(absRoot, cleanedRel string) error {
	parent := filepath.Dir(cleanedRel)
	if parent == "." {
		return nil
	}
	return mkdirTreeAt(absRoot, parent, 0o755)
}

func rootAndRel(root, rel string) (string, string, error) {
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", "", err
	}
	if r, err := filepath.EvalSymlinks(absRoot); err == nil {
		absRoot = r
	}
	cleaned := filepath.Clean(filepath.FromSlash(rel))
	return absRoot, cleaned, nil
}

func openFinalAt(absRoot, cleanedRel string, flags int, perm os.FileMode) (*os.File, error) {
	rootFD, err := unix.Open(absRoot, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = unix.Close(rootFD) }()

	parts := splitRelParts(cleanedRel)
	if len(parts) == 0 {
		return nil, fmt.Errorf("empty path rejected")
	}
	curFD := rootFD
	closeCur := false
	for i, name := range parts {
		last := i == len(parts)-1
		if last {
			fd, err := unix.Openat(curFD, name, flags, uint32(FileModePerm(perm)))
			if closeCur {
				_ = unix.Close(curFD)
			}
			if err != nil {
				return nil, err
			}
			f := os.NewFile(uintptr(fd), filepath.Join(absRoot, cleanedRel))
			if err := verifyOpenedUnder(absRoot, f); err != nil {
				_ = f.Close()
				return nil, err
			}
			return f, nil
		}
		fd, err := unix.Openat(curFD, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
		if err != nil {
			if closeCur {
				_ = unix.Close(curFD)
			}
			return nil, err
		}
		if closeCur {
			_ = unix.Close(curFD)
		}
		curFD = fd
		closeCur = true
	}
	return nil, fmt.Errorf("empty path rejected")
}

func verifyOpenedUnder(absRoot string, f *os.File) error {
	resolved, err := openedPath(f)
	if err != nil {
		return err
	}
	canonRoot, err := canonicalPath(absRoot)
	if err != nil {
		return err
	}
	canonResolved, err := canonicalPath(resolved)
	if err != nil {
		return err
	}
	return mustUnder(canonRoot, canonResolved)
}

// RenameWithinRoot renames oldAbs to root/dstRel using renameat under the root directory fd.
func RenameWithinRoot(root, oldAbs, dstRel string) error {
	if err := VerifyUnderRoot(root, oldAbs); err != nil {
		return err
	}
	if _, err := Confine(root, dstRel); err != nil {
		return err
	}
	parent := filepath.Dir(filepath.FromSlash(dstRel))
	if parent != "." {
		if _, err := EnsureTree(root, parent); err != nil {
			return err
		}
	}
	absRoot, err := canonicalPath(root)
	if err != nil {
		return err
	}
	oldCanon, err := canonicalPath(oldAbs)
	if err != nil {
		return err
	}
	oldRel, err := filepath.Rel(absRoot, oldCanon)
	if err != nil || oldRel == ".." || strings.HasPrefix(oldRel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("temp escapes root")
	}
	oldRel = filepath.ToSlash(oldRel)
	dstSlash := filepath.ToSlash(filepath.Clean(filepath.FromSlash(dstRel)))

	rootFD, err := unix.Open(absRoot, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(rootFD) }()
	if err := unix.Renameat(rootFD, oldRel, rootFD, dstSlash); err != nil {
		return err
	}
	// Re-verify destination resolves under root after rename.
	dstAbs, err := Confine(root, dstRel)
	if err != nil {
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
