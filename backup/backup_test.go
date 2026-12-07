package backup

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func fixtureService(name string) Service {
	s := Service{Name: name, Image: "sha256:" + strings.Repeat("a", 64), SourceContainer: "source-" + name, SourceVolume: "source-" + name + "-data", Archive: name + ".tar"}
	if strings.HasPrefix(name, "kv") {
		s.Command = []string{"kvnode"}
		s.Env = []string{"KV_ID=" + strings.TrimPrefix(name, "kv"), "KV_DATA_DIR=/data", "KV_TRANSACTIONS=true", "KV_PEERS=1=kv1:7000,2=kv2:7000,3=kv3:7000", "KV_SPLITS=m", "KV_METADATA_URL=http://metadata:8080", "KV_METADATA_URLS=http://metadata:8080,http://metadata2:8080,http://metadata3:8080", "KV_LISTEN=:7000", "KV_HTTP_LISTEN=:8080"}
	} else {
		id := strings.TrimPrefix(name, "metadata")
		if id == "" {
			id = "1"
		}
		s.Command = []string{"python", "-m", "backend.cmd.metadata"}
		s.WorkingDir = "/app"
		s.Env = []string{"METADATA_NODE_ID=" + id, "METADATA_DATA_DIR=/data", "METADATA_PEERS=1=metadata:9090,2=metadata2:9090,3=metadata3:9090", "METADATA_HTTP_PEERS=1=metadata:8080,2=metadata2:8080,3=metadata3:8080", "RANGE_NODES=1=kv1:8080,2=kv2:8080,3=kv3:8080", "METADATA_HTTP_ADDR=0.0.0.0:8080", "METADATA_RAFT_ADDR=0.0.0.0:9090"}
	}
	return s
}

func archiveBytes(t *testing.T, service, root string) []byte {
	t.Helper()
	var out bytes.Buffer
	w := tar.NewWriter(&out)
	if root != "" {
		if err := w.WriteHeader(&tar.Header{Name: root, Typeflag: tar.TypeDir, Mode: 0755}); err != nil {
			t.Fatal(err)
		}
	}
	files := map[string]string{"metadata.sqlite3": "sqlite fixture", "metadata.sqlite3-wal": "wal fixture", "metadata.sqlite3-shm": "shm fixture"}
	if strings.HasPrefix(service, "kv") {
		files = map[string]string{"range-1/CURRENT": "MANIFEST-1", "range-1/txn-checkpoint": "mvcc-and-intents", "range-2/CURRENT": "MANIFEST-2", "range-2/raft-log": "durable entries"}
	}
	for name, data := range files {
		if root != "" {
			name = root + "/" + name
		}
		if err := w.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0600, Size: int64(len(data))}); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(data)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

type fakeDocker struct {
	t          *testing.T
	running    map[string]bool
	calls      [][]string
	archives   map[string][]byte
	labels     map[string]string
	failCopy   bool
	failStop   bool
	failStart  bool
	existing   bool
	volumeRace bool
}

func newDocker(t *testing.T) *fakeDocker {
	f := &fakeDocker{t: t, running: map[string]bool{}, archives: map[string][]byte{}, labels: map[string]string{}}
	for _, name := range Services {
		f.running["source-"+name] = true
		f.archives[name] = archiveBytes(t, name, "data")
	}
	return f
}
func (f *fakeDocker) Run(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	f.calls = append(f.calls, append([]string{}, args...))
	write := func(value any) error {
		data, err := json.Marshal(value)
		if err != nil {
			return err
		}
		_, err = out.Write(data)
		return err
	}
	plain := func(value string) error { _, err := io.WriteString(out, value); return err }
	if args[0] == "compose" {
		if args[len(args)-3] == "config" {
			return plain(`{"name":"source"}`)
		}
		if args[len(args)-2] == "-aq" {
			return plain("source-" + args[len(args)-1])
		}
		return fmt.Errorf("unexpected compose args %v", args)
	}
	switch args[0] {
	case "inspect":
		id := args[1]
		name := strings.TrimPrefix(id, "source-")
		s := fixtureService(name)
		return write([]any{map[string]any{"Id": id, "Image": s.Image, "State": map[string]bool{"Running": f.running[id]}, "Config": map[string]any{"Env": s.Env, "Entrypoint": s.Command[:1], "Cmd": s.Command[1:], "WorkingDir": s.WorkingDir, "Labels": map[string]string{"com.docker.compose.project": "source", "com.docker.compose.service": name}}, "Mounts": []any{map[string]string{"Type": "volume", "Name": s.SourceVolume, "Destination": "/data"}}}})
	case "ps":
		for _, name := range Services {
			if args[len(args)-1] == "volume=source-"+name+"-data" && f.running["source-"+name] {
				return plain("source-" + name)
			}
		}
		return nil
	case "stop":
		for _, id := range args[3:] {
			f.running[id] = false
		}
		if f.failStop {
			return errors.New("stop interrupted after partial work")
		}
		return nil
	case "start":
		if f.failStart {
			return errors.New("start failed")
		}
		for _, id := range args[1:] {
			f.running[id] = true
		}
		return nil
	case "cp":
		if f.failCopy {
			return errors.New("copy failed")
		}
		if args[len(args)-1] == "-" {
			for _, running := range f.running {
				if running {
					return errors.New("copy while a source is running")
				}
			}
			name := strings.TrimSuffix(strings.TrimPrefix(args[1], "source-"), ":/data/.")
			_, err := out.Write(f.archives[name])
			return err
		}
		// Destination copy must receive a verified, canonical tar.
		r := tar.NewReader(in)
		for {
			h, err := r.Next()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			if strings.HasPrefix(h.Name, "data/") {
				return errors.New("nested data wrapper in restore")
			}
		}
	case "container":
		if f.existing {
			return plain("restore-kv1")
		}
		return nil
	case "volume":
		switch args[1] {
		case "ls":
			return nil
		case "create":
			f.labels[args[len(args)-1]] = strings.TrimPrefix(args[3], "kvbackup.restore=")
			return plain(args[len(args)-1])
		case "inspect":
			owner := f.labels[args[2]]
			if f.volumeRace {
				owner = "someone-else"
			}
			return write([]any{map[string]any{"Labels": map[string]string{"kvbackup.restore": owner}}})
		}
	case "network":
		if args[1] == "ls" {
			return nil
		}
		return plain("new-network-id")
	case "image":
		return plain(`[{"Id":"local-image"}]`)
	case "create":
		return plain("clone-" + args[2])
	}
	return fmt.Errorf("unexpected docker operation %v", args)
}

func backupFixture(t *testing.T) (string, Manifest) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "backup")
	f := newDocker(t)
	e := Engine{Runner: f, ComposeFiles: []string{"base.yml", "txn.yml"}}
	m, err := e.Create(context.Background(), dir)
	if err != nil {
		t.Fatal(err)
	}
	return dir, m
}

func TestColdBackupStopsAllSixAndPreservesFullArchives(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "new")
	f := newDocker(t)
	e := Engine{Runner: f, ComposeFiles: []string{"base.yml", "txn.yml"}}
	m, err := e.Create(context.Background(), dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Services) != 6 || m.Quiesced.Before(m.Created) {
		t.Fatal("incomplete snapshot boundary")
	}
	for _, running := range f.running {
		if !running {
			t.Fatal("source was not restarted")
		}
	}
	checked, err := Verify(dir)
	if err != nil || len(checked.Services) != 6 {
		t.Fatalf("verification: %+v %v", checked, err)
	}
	if _, err := e.Create(context.Background(), dir); err == nil {
		t.Fatal("existing backup overwritten")
	}
}

func TestCopyAndStopFailuresAlwaysRestartSourceAndPublishNoManifest(t *testing.T) {
	for _, kind := range []string{"copy", "stop"} {
		t.Run(kind, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "new")
			f := newDocker(t)
			f.failCopy = kind == "copy"
			f.failStop = kind == "stop"
			e := Engine{Runner: f, ComposeFiles: []string{"base.yml", "txn.yml"}}
			if _, err := e.Create(context.Background(), dir); err == nil {
				t.Fatal("failure hidden")
			}
			for _, running := range f.running {
				if !running {
					t.Fatal("source left stopped")
				}
			}
			if _, err := os.Stat(filepath.Join(dir, "manifest.json")); !os.IsNotExist(err) {
				t.Fatal("partial backup published")
			}
		})
	}
}

func TestRestoreUsesFreshVolumesPrivateNetworkAndPinnedImages(t *testing.T) {
	dir, m := backupFixture(t)
	f := newDocker(t)
	f.calls = nil
	e := Engine{Runner: f}
	r, err := e.Restore(context.Background(), dir, "restore", true)
	if err != nil {
		t.Fatal(err)
	}
	if !r.Started || len(r.Containers) != 6 || len(r.Volumes) != 6 {
		t.Fatal(r)
	}
	for _, args := range f.calls {
		if args[0] == "create" {
			joined := strings.Join(args, " ")
			if strings.Contains(joined, "--publish") || strings.Contains(joined, "source-kv") {
				t.Fatal("clone touched source or exposed ports", args)
			}
			if !strings.Contains(joined, m.Services[0].Image) || !strings.Contains(joined, "--network new-network-id") {
				t.Fatal("unversioned image/network", args)
			}
		}
		if args[0] == "stop" {
			t.Fatal("successful isolated restore stopped containers")
		}
	}
	if f.calls[len(f.calls)-1][0] != "start" {
		t.Fatal("started before finishing copies")
	}
}

func TestRestoreRejectsCorruptionBeforeAnyDockerOperation(t *testing.T) {
	dir, _ := backupFixture(t)
	if err := os.WriteFile(filepath.Join(dir, "kv2.tar"), []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	f := newDocker(t)
	f.calls = nil
	if _, err := (Engine{Runner: f}).Restore(context.Background(), dir, "restore", true); err == nil {
		t.Fatal("corruption accepted")
	}
	if len(f.calls) != 0 {
		t.Fatal("Docker mutated before archive verification")
	}
}

func TestRestoreRefusesExistingOrRacedTargets(t *testing.T) {
	dir, _ := backupFixture(t)
	for _, race := range []bool{false, true} {
		f := newDocker(t)
		f.existing = !race
		f.volumeRace = race
		f.calls = nil
		if _, err := (Engine{Runner: f}).Restore(context.Background(), dir, "restore", true); err == nil {
			t.Fatal("target reused")
		}
		for _, args := range f.calls {
			if args[0] == "cp" || args[0] == "start" {
				t.Fatal("unowned target written or started")
			}
		}
	}
}

func TestNormalizeRejectsLinksTraversalDuplicatesAndTruncation(t *testing.T) {
	for _, headers := range [][]tar.Header{
		{{Name: "../escape", Typeflag: tar.TypeReg}}, {{Name: "/absolute", Typeflag: tar.TypeReg}},
		{{Name: "dir\\escape", Typeflag: tar.TypeReg}}, {{Name: "link", Typeflag: tar.TypeSymlink, Linkname: "/etc"}},
		{{Name: "hard", Typeflag: tar.TypeLink, Linkname: "other"}}, {{Name: "device", Typeflag: tar.TypeChar}},
		{{Name: "file", Typeflag: tar.TypeReg}, {Name: "file", Typeflag: tar.TypeReg}},
	} {
		var raw bytes.Buffer
		w := tar.NewWriter(&raw)
		for _, h := range headers {
			if err := w.WriteHeader(&h); err != nil {
				t.Fatal(err)
			}
		}
		w.Close()
		if err := Normalize(&raw, io.Discard); err == nil {
			t.Fatal("unsafe archive accepted", headers)
		}
	}
	raw := archiveBytes(t, "metadata", ".")
	if err := Normalize(bytes.NewReader(raw[:600]), io.Discard); err == nil {
		t.Fatal("truncated member accepted")
	}
}

func TestManifestRejectsUnsafeLayoutsAndExternalClusterAddresses(t *testing.T) {
	dir, m := backupFixture(t)
	m.Services[0].Archive = "../outside.tar"
	if err := validateManifest(m); err == nil {
		t.Fatal("manifest path traversal accepted")
	}
	s := fixtureService("kv1")
	s.Env = append(s.Env, "KV_METADATA_URL=https://external.invalid")
	if err := validateService(s); err == nil {
		t.Fatal("external metadata endpoint cloned")
	}
	if _, err := (Engine{Runner: newDocker(t)}).Restore(context.Background(), dir, "source", false); err == nil {
		t.Fatal("restore reused source project")
	}
	if _, err := (Engine{Runner: newDocker(t)}).Restore(context.Background(), dir, "../source", false); err == nil {
		t.Fatal("unsafe resource prefix")
	}
}

func TestIncompleteBackupCannotBeVerified(t *testing.T) {
	dir := t.TempDir()
	if _, err := Verify(dir); err == nil {
		t.Fatal("missing manifest accepted")
	}
	m := Manifest{Version: 1, Method: "cold-six-volume-v1", SourceProject: "source", Created: time.Now(), Quiesced: time.Now()}
	data, _ := json.Marshal(m)
	os.WriteFile(filepath.Join(dir, "manifest.json"), data, 0600)
	if _, err := Verify(dir); err == nil {
		t.Fatal("missing replicas accepted")
	}
}

func TestDatabaseMarkersMustBeFilesAndAllPayloadsArePreserved(t *testing.T) {
	for _, name := range []string{"kv1", "metadata"} {
		t.Run(name, func(t *testing.T) {
			original := archiveBytes(t, name, "data")
			var normalized bytes.Buffer
			if err := Normalize(bytes.NewReader(original), &normalized); err != nil {
				t.Fatal(err)
			}
			read := func(data []byte, prefix string) map[string]string {
				out := map[string]string{}
				r := tar.NewReader(bytes.NewReader(data))
				for {
					h, err := r.Next()
					if err == io.EOF {
						return out
					}
					if err != nil {
						t.Fatal(err)
					}
					if h.Typeflag == tar.TypeDir {
						continue
					}
					payload, err := io.ReadAll(r)
					if err != nil {
						t.Fatal(err)
					}
					out[strings.TrimPrefix(h.Name, prefix)] = string(payload)
				}
			}
			before, after := read(original, "data/"), read(normalized.Bytes(), "")
			if len(before) != len(after) {
				t.Fatal("backup omitted payload files")
			}
			for key, value := range before {
				if after[key] != value {
					t.Fatal("payload changed", key)
				}
			}
			var invalid bytes.Buffer
			w := tar.NewWriter(&invalid)
			for key := range after {
				if err := w.WriteHeader(&tar.Header{Name: key, Typeflag: tar.TypeDir, Mode: 0700}); err != nil {
					t.Fatal(err)
				}
			}
			w.Close()
			file, err := os.CreateTemp(t.TempDir(), "archive")
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			if _, err := file.Write(invalid.Bytes()); err != nil {
				t.Fatal(err)
			}
			if err := validateArchive(file, fixtureService(name)); err == nil {
				t.Fatal("directory accepted as a database marker")
			}
		})
	}
}

type runnerFunc func(context.Context, []string, io.Reader, io.Writer) error

func (f runnerFunc) Run(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	return f(ctx, args, in, out)
}

func TestUnsupportedMountsAndRestartPoliciesFailBeforeStopping(t *testing.T) {
	for _, kind := range []string{"mount", "restart"} {
		t.Run(kind, func(t *testing.T) {
			f := newDocker(t)
			r := runnerFunc(func(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
				if args[0] != "inspect" {
					return f.Run(ctx, args, in, out)
				}
				var data bytes.Buffer
				if err := f.Run(ctx, args, in, &data); err != nil {
					return err
				}
				var records []map[string]any
				if err := json.Unmarshal(data.Bytes(), &records); err != nil {
					return err
				}
				if kind == "mount" {
					records[0]["Mounts"] = []any{map[string]string{"Type": "bind", "Destination": "/data"}}
				} else {
					records[0]["HostConfig"] = map[string]any{"RestartPolicy": map[string]string{"Name": "always"}}
				}
				return json.NewEncoder(out).Encode(records)
			})
			dir := filepath.Join(t.TempDir(), "backup")
			if _, err := (Engine{Runner: r, ComposeFiles: []string{"base.yml", "txn.yml"}}).Create(context.Background(), dir); err == nil {
				t.Fatal("unsafe source accepted")
			}
			for _, args := range f.calls {
				if args[0] == "stop" || args[0] == "cp" || args[0] == "start" {
					t.Fatal("source mutated before preflight", args)
				}
			}
			if _, err := os.Stat(dir); !os.IsNotExist(err) {
				t.Fatal("created backup before preflight passed")
			}
		})
	}
}

func TestCancellationFinishesStopBeforeRestart(t *testing.T) {
	f := newDocker(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := runnerFunc(func(phase context.Context, args []string, in io.Reader, out io.Writer) error {
		if args[0] == "stop" {
			cancel()
			if phase.Err() != nil {
				t.Fatal("stop phase inherited cancellation")
			}
		}
		return f.Run(phase, args, in, out)
	})
	_, err := (Engine{Runner: r, ComposeFiles: []string{"base.yml", "txn.yml"}}).Create(ctx, filepath.Join(t.TempDir(), "new"))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation missing: %v", err)
	}
	for _, running := range f.running {
		if !running {
			t.Fatal("cancellation left original stopped")
		}
	}
	for _, args := range f.calls {
		if args[0] == "cp" {
			t.Fatal("copied after cancellation")
		}
	}
}

func TestRestartFailureIsReportedEvenWithValidBackup(t *testing.T) {
	f := newDocker(t)
	f.failStart = true
	dir := filepath.Join(t.TempDir(), "new")
	_, err := (Engine{Runner: f, ComposeFiles: []string{"base.yml", "txn.yml"}}).Create(context.Background(), dir)
	if err == nil || !strings.Contains(err.Error(), "original cluster restart failed") {
		t.Fatalf("restart failure hidden: %v", err)
	}
	if _, err := Verify(dir); err != nil {
		t.Fatal("complete backup lost because restart failed", err)
	}
}

func TestPartialRestoreAndStartFailureNeverTouchOriginals(t *testing.T) {
	dir, _ := backupFixture(t)
	for _, failure := range []string{"copy", "start"} {
		t.Run(failure, func(t *testing.T) {
			f := newDocker(t)
			f.failCopy = failure == "copy"
			f.failStart = failure == "start"
			f.calls = nil
			r, err := (Engine{Runner: f}).Restore(context.Background(), dir, "restore", true)
			if err == nil || r.Started || len(r.Containers) == 0 {
				t.Fatalf("partial clone not reported: %+v %v", r, err)
			}
			for id, running := range f.running {
				if strings.HasPrefix(id, "source-") && !running {
					t.Fatal("original stopped by clone failure")
				}
			}
			for _, args := range f.calls {
				if args[0] == "stop" {
					for _, id := range args[3:] {
						if !strings.HasPrefix(id, "clone-") {
							t.Fatal("rollback stopped source", id)
						}
					}
				}
				if failure == "copy" && args[0] == "start" {
					t.Fatal("started an incompletely copied clone")
				}
			}
		})
	}
}
