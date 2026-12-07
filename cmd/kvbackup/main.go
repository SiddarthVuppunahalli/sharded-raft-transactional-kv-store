// kvbackup creates all-volume cold backups and restores fresh isolated clones.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/SiddarthVuppunahalli/sharded-raft-transactional-kv-store/backup"
)

func run() error {
	if len(os.Args) < 2 {
		return fmt.Errorf("usage: kvbackup create --out NEW_DIR | verify --dir BACKUP | restore --dir BACKUP --target NEW_NAME [--start]")
	}
	flags := flag.NewFlagSet(os.Args[1], flag.ContinueOnError)
	dir := flags.String("dir", "", "backup directory to verify or restore")
	out := flags.String("out", "", "new backup output directory")
	target := flags.String("target", "", "new isolated restore resource prefix")
	start := flags.Bool("start", false, "start restored containers after all six archives are copied")
	project := flags.String("project", "", "source Compose project override")
	workdir := flags.String("workdir", ".", "source repository root")
	timeout := flags.Duration("timeout", 15*time.Minute, "overall Docker operation timeout")
	if err := flags.Parse(os.Args[2:]); err != nil {
		return err
	}
	e := backup.Engine{Runner: backup.ExecRunner{Dir: *workdir}, Project: *project, ComposeFiles: []string{"docker-compose.yml", "deploy/docker-compose.transactions.yml"}}
	parent, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	ctx, cancel := context.WithTimeout(parent, *timeout)
	defer cancel()
	var value any
	var err error
	switch os.Args[1] {
	case "create":
		if *out == "" {
			return fmt.Errorf("--out is required")
		}
		value, err = e.Create(ctx, *out)
	case "verify":
		if *dir == "" {
			return fmt.Errorf("--dir is required")
		}
		value, err = backup.Verify(*dir)
	case "restore":
		if *dir == "" || *target == "" {
			return fmt.Errorf("--dir and --target are required")
		}
		value, err = e.Restore(ctx, *dir, *target, *start)
	default:
		return fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		if restored, ok := value.(backup.RestoreResult); ok {
			_ = json.NewEncoder(os.Stdout).Encode(restored)
		}
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(value)
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
