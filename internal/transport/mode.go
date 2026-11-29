package transport

import "os"

// FileModePerm returns only permission bits (0777), stripping setuid/setgid/sticky and file type bits.
func FileModePerm(mode os.FileMode) os.FileMode {
	return mode & os.ModePerm
}
