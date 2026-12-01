// Package backup implements offline, all-replica backups of the transaction
// Compose deployment. Restoration creates an isolated clone, never overwrites.
package backup

import (
	"archive/tar"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
)

func safeName(name string) (string, error) {
	if strings.ContainsAny(name, "\\\x00") || strings.HasPrefix(name, "/") {
		return "", fmt.Errorf("unsafe archive path %q", name)
	}
	for _, part := range strings.Split(name, "/") {
		if part == ".." {
			return "", fmt.Errorf("archive traversal %q", name)
		}
	}
	clean := path.Clean(name)
	if clean == ".." || strings.HasPrefix(clean, "../") {
		return "", fmt.Errorf("archive traversal %q", name)
	}
	return clean, nil
}

// Normalize strips docker cp's optional /data basename wrapper, creates a flat
// archive for /data, and refuses links/devices/duplicate names. It never extracts
// files on the host. Only regular database files and directories are supported.
func Normalize(src io.Reader, dst io.Writer) error {
	r, w := tar.NewReader(src), tar.NewWriter(dst)
	seen := map[string]bool{}
	first, wrapped := true, false
	for {
		h, err := r.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		name, err := safeName(h.Name)
		if err != nil {
			return err
		}
		if h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeRegA && h.Typeflag != tar.TypeDir {
			return fmt.Errorf("unsupported archive member %q type %d", h.Name, h.Typeflag)
		}
		if first {
			wrapped = name == "data" && h.Typeflag == tar.TypeDir
			first = false
		}
		if wrapped {
			if name == "data" {
				continue
			}
			if !strings.HasPrefix(name, "data/") {
				return fmt.Errorf("mixed archive root %q", name)
			}
			name = strings.TrimPrefix(name, "data/")
		}
		if name == "." {
			if h.Typeflag != tar.TypeDir {
				return fmt.Errorf("archive root must be directory")
			}
			continue
		}
		if seen[name] {
			return fmt.Errorf("duplicate archive member %q", name)
		}
		seen[name] = true
		copy := *h
		if copy.Typeflag == tar.TypeRegA {
			copy.Typeflag = tar.TypeReg
		}
		copy.Name = name
		copy.Linkname = ""
		copy.PAXRecords = nil
		copy.Xattrs = nil
		copy.Format = tar.FormatPAX
		copy.Mode &= 0777
		if err := w.WriteHeader(&copy); err != nil {
			return err
		}
		if h.Typeflag != tar.TypeDir {
			if _, err := io.CopyN(w, r, h.Size); err != nil {
				return err
			}
		}
	}
	if len(seen) == 0 {
		return fmt.Errorf("empty data archive")
	}
	return w.Close()
}

// validateArchive checks the exact layout before any Docker restore mutation.
func validateArchive(f *os.File, service Service) error {
	if _, err := f.Seek(0, 0); err != nil {
		return err
	}
	r := tar.NewReader(f)
	seen := map[string]bool{}
	regular := map[string]bool{}
	for {
		h, err := r.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		name, err := safeName(h.Name)
		if err != nil {
			return err
		}
		if name == "." || name != h.Name || seen[name] {
			return fmt.Errorf("noncanonical or duplicate archive member %q", h.Name)
		}
		seen[name] = true
		if h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeDir {
			return fmt.Errorf("unsupported archive member %q", name)
		}
		regular[name] = h.Typeflag == tar.TypeReg
		if _, err := io.Copy(io.Discard, r); err != nil {
			return err
		}
	}
	if strings.HasPrefix(service.Name, "kv") {
		count := 1
		for _, split := range strings.Split(envMap(service.Env)["KV_SPLITS"], ",") {
			if strings.TrimSpace(split) != "" {
				count++
			}
		}
		for i := 1; i <= count; i++ {
			if !regular[fmt.Sprintf("range-%d/CURRENT", i)] {
				return fmt.Errorf("%s missing range-%d/CURRENT", service.Name, i)
			}
		}
	} else if !regular["metadata.sqlite3"] {
		return fmt.Errorf("%s missing metadata.sqlite3", service.Name)
	}
	_, err := f.Seek(0, 0)
	return err
}

func digest(f *os.File) (string, int64, error) {
	if _, err := f.Seek(0, 0); err != nil {
		return "", 0, err
	}
	h := sha256.New()
	size, err := io.Copy(h, f)
	if err != nil {
		return "", size, err
	}
	if err != nil {
		return "", 0, err
	}
	_, err = f.Seek(0, 0)
	return hex.EncodeToString(h.Sum(nil)), size, err
}
