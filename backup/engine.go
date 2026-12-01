package backup

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// Runner never invokes a shell. Streams are used for database tar archives.
type Runner interface {
	Run(context.Context, []string, io.Reader, io.Writer) error
}
type ExecRunner struct{ Dir string }

func (r ExecRunner) Run(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Dir = r.Dir
	cmd.Stdin = in
	cmd.Stdout = out
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("docker %s failed: %w: %s", args[0], err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

type Engine struct {
	Runner       Runner
	ComposeFiles []string
	Project      string
}

func (e Engine) run(ctx context.Context, args ...string) (string, error) {
	var out bytes.Buffer
	err := e.Runner.Run(ctx, args, nil, &out)
	return strings.TrimSpace(out.String()), err
}
func (e Engine) compose(args ...string) []string {
	out := []string{"compose"}
	for _, f := range e.ComposeFiles {
		out = append(out, "-f", f)
	}
	if e.Project != "" {
		out = append(out, "--project-name", e.Project)
	}
	return append(out, args...)
}

type container struct {
	ID         string `json:"Id"`
	Image      string
	State      struct{ Running bool }
	HostConfig struct {
		RestartPolicy struct{ Name string }
	}
	Config struct {
		Env        []string
		Cmd        []string
		Entrypoint []string
		WorkingDir string
		User       string
		Labels     map[string]string
	}
	Mounts []struct {
		Type        string
		Name        string
		Destination string
	}
}

func (e Engine) inspect(ctx context.Context, id string) (container, error) {
	var result []container
	data, err := e.run(ctx, "inspect", id)
	if err != nil {
		return container{}, err
	}
	if err := json.Unmarshal([]byte(data), &result); err != nil {
		return container{}, err
	}
	if len(result) != 1 {
		return container{}, fmt.Errorf("expected one container")
	}
	return result[0], nil
}
func (e Engine) discover(ctx context.Context) (Manifest, error) {
	m := Manifest{Version: 1, Method: "cold-six-volume-v1", Created: time.Now().UTC()}
	data, err := e.run(ctx, e.compose("config", "--format", "json")...)
	if err != nil {
		return m, err
	}
	var cfg struct{ Name string }
	if err := json.Unmarshal([]byte(data), &cfg); err != nil {
		return m, err
	}
	if cfg.Name == "" {
		return m, fmt.Errorf("Compose project is missing")
	}
	m.SourceProject = cfg.Name
	volumes := map[string]bool{}
	var splits string
	splitSet := false
	for _, name := range Services {
		data, err := e.run(ctx, e.compose("ps", "-aq", name)...)
		if err != nil {
			return m, err
		}
		ids := strings.Fields(data)
		if len(ids) != 1 {
			return m, fmt.Errorf("expected one existing %s container", name)
		}
		c, err := e.inspect(ctx, ids[0])
		if err != nil {
			return m, err
		}
		if c.ID == "" || !c.State.Running || c.Config.Labels["com.docker.compose.project"] != cfg.Name || c.Config.Labels["com.docker.compose.service"] != name {
			return m, fmt.Errorf("%s must be a running container of the selected project", name)
		}
		if policy := c.HostConfig.RestartPolicy.Name; policy != "" && policy != "no" {
			return m, fmt.Errorf("%s must disable automatic restart before cold backup", name)
		}
		s := Service{Name: name, Image: c.Image, Env: c.Config.Env, Command: append(append([]string{}, c.Config.Entrypoint...), c.Config.Cmd...), WorkingDir: c.Config.WorkingDir, User: c.Config.User, SourceContainer: c.ID, Archive: name + ".tar"}
		for _, mount := range c.Mounts {
			if mount.Destination != "/data" || mount.Type != "volume" {
				return m, fmt.Errorf("%s has an unsupported mount; only its named /data volume is cloneable", name)
			}
			if mount.Destination == "/data" && mount.Type == "volume" {
				if s.SourceVolume != "" {
					return m, fmt.Errorf("duplicate data mount")
				}
				s.SourceVolume = mount.Name
			}
		}
		if s.SourceVolume == "" || volumes[s.SourceVolume] {
			return m, fmt.Errorf("%s requires a separate named /data volume", name)
		}
		volumes[s.SourceVolume] = true
		if err := validateService(s); err != nil {
			return m, err
		}
		consumers, err := e.run(ctx, "ps", "-q", "--filter", "volume="+s.SourceVolume)
		if err != nil {
			return m, err
		}
		for _, id := range strings.Fields(consumers) {
			if !strings.HasPrefix(c.ID, id) {
				return m, fmt.Errorf("%s data volume has another running consumer", name)
			}
		}
		if strings.HasPrefix(name, "kv") {
			v := envMap(s.Env)["KV_SPLITS"]
			if splitSet && v != splits {
				return m, fmt.Errorf("KV splits disagree")
			}
			splits = v
			splitSet = true
		}
		m.Services = append(m.Services, s)
	}
	return m, nil
}

func (e Engine) resume(ids []string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	var stopped []string
	var failures []error
	for _, id := range ids {
		c, err := e.inspect(ctx, id)
		if err != nil {
			failures = append(failures, err)
			continue
		}
		if !c.State.Running {
			stopped = append(stopped, id)
		}
	}
	if len(stopped) > 0 {
		_, err := e.run(ctx, append([]string{"start"}, stopped...)...)
		failures = append(failures, err)
	}
	return errors.Join(failures...)
}

// Create captures all six stopped volumes and always attempts to restart the
// original containers after a stop attempt, including cancellation/copy failure.
// Partial output has no published manifest and is never a valid backup.
func (e Engine) Create(ctx context.Context, dir string) (m Manifest, result error) {
	m, err := e.discover(ctx)
	if err != nil {
		return m, err
	}
	dir, err = filepath.Abs(dir)
	if err != nil {
		return m, err
	}
	if err := os.MkdirAll(filepath.Dir(dir), 0700); err != nil {
		return m, err
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		return m, fmt.Errorf("backup output must be new: %w", err)
	}
	ids := []string{}
	for _, s := range m.Services {
		ids = append(ids, s.SourceContainer)
	}
	if err := ctx.Err(); err != nil {
		return m, err
	}
	defer func() {
		if err := e.resume(ids); err != nil {
			result = errors.Join(result, fmt.Errorf("original cluster restart failed: %w", err))
		}
	}()
	// A canceled Docker CLI does not cancel a daemon-side stop. Finish the
	// bounded stop phase before resuming, so a late stop cannot undo restart.
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 90*time.Second)
	_, stopErr := e.run(stopCtx, append([]string{"stop", "--time", "30"}, ids...)...)
	stopCancel()
	if stopErr != nil {
		return m, stopErr
	}
	if err := ctx.Err(); err != nil {
		return m, err
	}
	for _, id := range ids {
		c, err := e.inspect(ctx, id)
		if err != nil {
			return m, err
		}
		if c.State.Running {
			return m, fmt.Errorf("source container is still running; refusing live copy")
		}
	}
	m.Quiesced = time.Now().UTC()
	for _, s := range m.Services {
		consumers, err := e.run(ctx, "ps", "-q", "--filter", "volume="+s.SourceVolume)
		if err != nil {
			return m, err
		}
		if consumers != "" {
			return m, fmt.Errorf("volume %s is still in use", s.SourceVolume)
		}
	}
	for i := range m.Services {
		s := &m.Services[i]
		raw, err := os.CreateTemp(dir, "."+s.Name+"-raw-")
		if err != nil {
			return m, err
		}
		err = e.Runner.Run(ctx, []string{"cp", s.SourceContainer + ":/data/.", "-"}, nil, raw)
		if err != nil {
			raw.Close()
			return m, err
		}
		if _, err := raw.Seek(0, 0); err != nil {
			raw.Close()
			return m, err
		}
		f, err := os.OpenFile(filepath.Join(dir, s.Archive), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			raw.Close()
			return m, err
		}
		err = Normalize(raw, f)
		if err == nil {
			err = f.Sync()
		}
		if err == nil {
			err = validateArchive(f, *s)
		}
		if err == nil {
			s.SHA256, s.Bytes, err = digest(f)
		}
		closeErr := f.Close()
		raw.Close()
		if err != nil {
			return m, err
		}
		if closeErr != nil {
			return m, closeErr
		}
		if err := os.Remove(raw.Name()); err != nil {
			return m, err
		}
	}
	if err := validateManifest(m); err != nil {
		return m, err
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return m, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "manifest.tmp"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return m, err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return m, err
	}
	if closeErr != nil {
		return m, closeErr
	}
	if err := os.Rename(filepath.Join(dir, "manifest.tmp"), filepath.Join(dir, "manifest.json")); err != nil {
		return m, err
	}
	return m, nil
}

type RestoreResult struct {
	Target     string            `json:"target"`
	Network    string            `json:"network"`
	Owner      string            `json:"owner"`
	Containers map[string]string `json:"containers"`
	Volumes    map[string]string `json:"volumes"`
	Started    bool              `json:"started"`
}

func (e Engine) assertFresh(ctx context.Context, target string) error {
	names := []string{target + "-kvnet"}
	for _, s := range Services {
		names = append(names, target+"-"+s, target+"-"+s+"-data")
	}
	for _, kind := range []string{"container", "volume", "network"} {
		format := "{{.Name}}"
		if kind == "container" {
			format = "{{.Names}}"
		}
		args := []string{kind, "ls", "--format", format}
		if kind == "container" {
			args = []string{kind, "ls", "-a", "--format", format}
		}
		data, err := e.run(ctx, args...)
		if err != nil {
			return err
		}
		for _, existing := range strings.Fields(data) {
			for _, wanted := range names {
				if existing == wanted {
					return fmt.Errorf("restore target resource already exists: %s", wanted)
				}
			}
		}
	}
	return nil
}

// Restore validates EVERY archive before creating any Docker object. Only fresh
// volumes and an isolated network are allowed. No source object is modified.
// On failure, partial clone objects are retained for inspection, never started.
func (e Engine) Restore(ctx context.Context, dir, target string, start bool) (RestoreResult, error) {
	out := RestoreResult{Target: target, Network: target + "-kvnet", Containers: map[string]string{}, Volumes: map[string]string{}}
	if !targetName.MatchString(target) {
		return out, fmt.Errorf("target must be 3..40 lowercase letters/digits/hyphens starting with a letter")
	}
	m, files, err := openBackup(dir)
	if err != nil {
		return out, err
	}
	defer func() {
		for _, f := range files {
			f.Close()
		}
	}()
	if target == m.SourceProject {
		return out, fmt.Errorf("restore requires a different target project")
	}
	if err := e.assertFresh(ctx, target); err != nil {
		return out, err
	}
	for _, s := range m.Services {
		if _, err := e.run(ctx, "image", "inspect", s.Image); err != nil {
			return out, fmt.Errorf("required source image is unavailable: %w", err)
		}
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return out, err
	}
	out.Owner = hex.EncodeToString(nonce[:])
	label := "kvbackup.restore=" + out.Owner
	network, err := e.run(ctx, "network", "create", "--label", label, out.Network)
	if err != nil {
		return out, err
	}
	for _, s := range m.Services {
		volume := target + "-" + s.Name + "-data"
		if _, err := e.run(ctx, "volume", "create", "--label", label, volume); err != nil {
			return out, err
		}
		out.Volumes[s.Name] = volume
		// Docker volume create can return an existing volume. Check our nonce
		// before copying, closing the race after the inventory preflight.
		data, err := e.run(ctx, "volume", "inspect", volume)
		if err != nil {
			return out, err
		}
		var v []struct{ Labels map[string]string }
		if err := json.Unmarshal([]byte(data), &v); err != nil {
			return out, err
		}
		if len(v) != 1 || v[0].Labels["kvbackup.restore"] != out.Owner {
			return out, fmt.Errorf("target volume is not owned by this restore")
		}
		args := []string{"create", "--name", target + "-" + s.Name, "--label", label, "--network", network, "--network-alias", s.Name, "--hostname", s.Name, "--mount", "type=volume,source=" + volume + ",target=/data", "--entrypoint", s.Command[0]}
		if s.WorkingDir != "" {
			args = append(args, "--workdir", s.WorkingDir)
		}
		if s.User != "" {
			args = append(args, "--user", s.User)
		}
		for _, env := range s.Env {
			args = append(args, "--env", env)
		}
		args = append(args, s.Image)
		args = append(args, s.Command[1:]...)
		id, err := e.run(ctx, args...)
		if err != nil {
			return out, err
		}
		out.Containers[s.Name] = id
		if err := e.Runner.Run(ctx, []string{"cp", "--archive", "-", id + ":/data"}, files[s.Name], io.Discard); err != nil {
			return out, err
		}
	}
	if start {
		ids := []string{}
		for _, name := range Services {
			ids = append(ids, out.Containers[name])
		}
		if err := ctx.Err(); err != nil {
			return out, err
		}
		startCtx, startCancel := context.WithTimeout(context.Background(), 90*time.Second)
		_, startErr := e.run(startCtx, append([]string{"start"}, ids...)...)
		startCancel()
		if startErr = errors.Join(startErr, ctx.Err()); startErr != nil {
			cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			_, stopErr := e.run(cleanup, append([]string{"stop", "--time", "10"}, ids...)...)
			return out, errors.Join(startErr, stopErr)
		}
		out.Started = true
	}
	return out, nil
}
