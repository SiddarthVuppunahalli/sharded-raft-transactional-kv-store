package backup

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

var Services = []string{"kv1", "kv2", "kv3", "metadata", "metadata2", "metadata3"}
var imageID = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
var targetName = regexp.MustCompile(`^[a-z][a-z0-9-]{2,39}$`)

type Service struct {
	Name            string   `json:"name"`
	Image           string   `json:"imageId"`
	Env             []string `json:"environment"`
	Command         []string `json:"command"`
	WorkingDir      string   `json:"workingDirectory"`
	User            string   `json:"user"`
	SourceContainer string   `json:"sourceContainer"`
	SourceVolume    string   `json:"sourceVolume"`
	Archive         string   `json:"archive"`
	SHA256          string   `json:"sha256"`
	Bytes           int64    `json:"bytes"`
}
type Manifest struct {
	Version       int       `json:"formatVersion"`
	Method        string    `json:"method"`
	SourceProject string    `json:"sourceProject"`
	Created       time.Time `json:"created"`
	Quiesced      time.Time `json:"quiesced"`
	Services      []Service `json:"services"`
}

func envMap(values []string) map[string]string {
	out := map[string]string{}
	for _, v := range values {
		k, value, ok := strings.Cut(v, "=")
		if ok {
			out[k] = value
		}
	}
	return out
}

func validateService(s Service) error {
	if s.User != "" && s.User != "root" && s.User != "0" {
		return fmt.Errorf("%s uses an unsupported non-root image user", s.Name)
	}
	if !imageID.MatchString(s.Image) {
		return fmt.Errorf("%s requires immutable image ID", s.Name)
	}
	e := envMap(s.Env)
	if strings.HasPrefix(s.Name, "kv") {
		if strings.Join(s.Command, " ") != "kvnode" || e["KV_ID"] != strings.TrimPrefix(s.Name, "kv") || e["KV_DATA_DIR"] != "/data" || e["KV_TRANSACTIONS"] != "true" {
			return fmt.Errorf("%s is not the supported persistent transaction node", s.Name)
		}
		if !samePeers(e["KV_PEERS"], "1=kv1:7000,2=kv2:7000,3=kv3:7000") {
			return fmt.Errorf("%s uses non-isolated KV peer addresses", s.Name)
		}
		valid := map[string]bool{"http://metadata:8080": true, "http://metadata2:8080": true, "http://metadata3:8080": true}
		if !valid[e["KV_METADATA_URL"]] {
			return fmt.Errorf("%s requires an internal metadata URL", s.Name)
		}
		for _, base := range strings.Split(e["KV_METADATA_URLS"], ",") {
			if base != "" && !valid[base] {
				return fmt.Errorf("external metadata fallback is not cloneable")
			}
		}
		if e["KV_LISTEN"] != ":7000" || e["KV_HTTP_LISTEN"] != ":8080" {
			return fmt.Errorf("nonstandard KV listen addresses are unsupported")
		}
		if e["KV_HTTP_PEERS"] != "" && !samePeers(e["KV_HTTP_PEERS"], "1=kv1:8080,2=kv2:8080,3=kv3:8080") {
			return fmt.Errorf("nonstandard HTTP peers are unsupported")
		}
	} else {
		id := strings.TrimPrefix(s.Name, "metadata")
		if id == "" {
			id = "1"
		}
		if strings.Join(s.Command, " ") != "python -m backend.cmd.metadata" || e["METADATA_NODE_ID"] != id || e["METADATA_DATA_DIR"] != "/data" {
			return fmt.Errorf("%s is not the supported metadata process", s.Name)
		}
		if !samePeers(e["METADATA_PEERS"], "1=metadata:9090,2=metadata2:9090,3=metadata3:9090") || !samePeers(e["METADATA_HTTP_PEERS"], "1=metadata:8080,2=metadata2:8080,3=metadata3:8080") || !samePeers(e["RANGE_NODES"], "1=kv1:8080,2=kv2:8080,3=kv3:8080") {
			return fmt.Errorf("%s uses non-isolated peer addresses", s.Name)
		}
		if e["METADATA_HTTP_ADDR"] != "0.0.0.0:8080" || e["METADATA_RAFT_ADDR"] != "0.0.0.0:9090" {
			return fmt.Errorf("nonstandard metadata listen addresses are unsupported")
		}
	}
	return nil
}

func samePeers(a, b string) bool {
	parse := func(v string) map[string]bool {
		m := map[string]bool{}
		for _, s := range strings.Split(v, ",") {
			m[strings.TrimSpace(s)] = true
		}
		return m
	}
	x, y := parse(a), parse(b)
	if len(x) != len(y) {
		return false
	}
	for key := range x {
		if !y[key] {
			return false
		}
	}
	return true
}

func validateManifest(m Manifest) error {
	if m.Version != 1 || m.Method != "cold-six-volume-v1" || m.SourceProject == "" || m.Created.IsZero() || m.Quiesced.IsZero() || m.Quiesced.Before(m.Created) || len(m.Services) != 6 {
		return fmt.Errorf("incomplete or unsupported backup manifest")
	}
	seen, volumes := map[string]bool{}, map[string]bool{}
	var splits string
	splitSet := false
	for _, s := range m.Services {
		known := false
		for _, name := range Services {
			known = known || name == s.Name
		}
		if !known || seen[s.Name] || s.Archive != s.Name+".tar" || s.Bytes <= 0 || !regexp.MustCompile(`^[a-f0-9]{64}$`).MatchString(s.SHA256) || s.SourceVolume == "" || volumes[s.SourceVolume] || s.SourceContainer == "" {
			return fmt.Errorf("invalid or duplicate service archive %q", s.Name)
		}
		seen[s.Name] = true
		volumes[s.SourceVolume] = true
		if err := validateService(s); err != nil {
			return err
		}
		if strings.HasPrefix(s.Name, "kv") {
			v := envMap(s.Env)["KV_SPLITS"]
			if splitSet && v != splits {
				return fmt.Errorf("KV nodes disagree on splits")
			}
			splits = v
			splitSet = true
		}
	}
	return nil
}

func openBackup(dir string) (Manifest, map[string]*os.File, error) {
	var m Manifest
	f, err := os.Open(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return m, nil, err
	}
	d := json.NewDecoder(io.LimitReader(f, 1<<20))
	d.DisallowUnknownFields()
	err = d.Decode(&m)
	if err == nil {
		var extra any
		if d.Decode(&extra) != io.EOF {
			err = fmt.Errorf("trailing manifest data")
		}
	}
	f.Close()
	if err != nil {
		return m, nil, err
	}
	if err = validateManifest(m); err != nil {
		return m, nil, err
	}
	files := map[string]*os.File{}
	fail := func(err error) (Manifest, map[string]*os.File, error) {
		for _, f := range files {
			f.Close()
		}
		return m, nil, err
	}
	for _, s := range m.Services {
		path := filepath.Join(dir, s.Archive)
		info, err := os.Lstat(path)
		if err != nil {
			return fail(err)
		}
		if !info.Mode().IsRegular() {
			return fail(fmt.Errorf("archive must be a regular file"))
		}
		f, err := os.Open(path)
		if err != nil {
			return fail(err)
		}
		files[s.Name] = f
		hash, size, err := digest(f)
		if err != nil {
			return fail(err)
		}
		if hash != s.SHA256 || size != s.Bytes {
			return fail(fmt.Errorf("%s checksum/size mismatch", s.Name))
		}
		if err := validateArchive(f, s); err != nil {
			return fail(fmt.Errorf("%s: %w", s.Name, err))
		}
	}
	return m, files, nil
}

func Verify(dir string) (Manifest, error) {
	m, files, err := openBackup(dir)
	for _, f := range files {
		f.Close()
	}
	return m, err
}
