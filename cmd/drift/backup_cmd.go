package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/drift/drift/internal/config"
	"github.com/drift/drift/internal/drop"
	"github.com/drift/drift/internal/remote"
	"github.com/spf13/cobra"
)

func newBackupCommand(cfgPathPtr *string) *cobra.Command {
	backupCmd := &cobra.Command{
		Use:   "backup",
		Short: "Incremental one-way backups (append-only, fast scan, optional remote version history)",
	}

	var listJSON bool
	listCmd := &cobra.Command{
		Use:   "list",
		Short: "List configured incremental backup tasks",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(*cfgPathPtr)
			if err != nil {
				return err
			}
			type row struct {
				config.BackupTaskConfig
				LastUpdatedAt string `json:"last_updated_at,omitempty"`
				LastUploaded  int    `json:"last_uploaded,omitempty"`
				LastSkipped   int    `json:"last_skipped,omitempty"`
				TrackedFiles  int    `json:"tracked_files,omitempty"`
			}
			rows := make([]row, 0, len(cfg.Backups))
			for _, b := range cfg.Backups {
				r := row{BackupTaskConfig: b}
				if st := remote.LoadBackupTaskState(cfg, b, ""); st != nil {
					r.LastUpdatedAt = st.UpdatedAt
					r.LastUploaded = st.LastUploaded
					r.LastSkipped = st.LastSkipped
					r.TrackedFiles = len(st.Files)
				}
				rows = append(rows, r)
			}
			if listJSON {
				b, _ := json.MarshalIndent(rows, "", "  ")
				fmt.Println(string(b))
				return nil
			}
			if len(rows) == 0 {
				fmt.Println("No backup tasks configured. Use 'drift backup add <name> --path <dir> --to <peer>' to add one.")
				return nil
			}
			for _, r := range rows {
				target := r.Target
				if target == "" {
					target = "(default server)"
				}
				last := "never"
				if r.LastUpdatedAt != "" {
					last = fmt.Sprintf("%s (tracked %d)", r.LastUpdatedAt, r.TrackedFiles)
				}
				fmt.Printf("- %-18s %s -> %s [%s, max_ver=%d] last=%s\n",
					r.Name, r.LocalPath, target, r.ConflictMode, r.MaxVersions, last)
			}
			return nil
		},
	}
	listCmd.Flags().BoolVar(&listJSON, "json", false, "output as JSON")
	backupCmd.AddCommand(listCmd)

	var (
		addPath         string
		addTarget       string
		addConflict     string
		addMaxVersions  int
		addIgnoreGit    bool
		addExtraIgnores []string
	)
	addCmd := &cobra.Command{
		Use:   "add <name>",
		Short: "Create or update an incremental backup task",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name, err := drop.SanitizeBackupTask(args[0])
			if err != nil {
				return err
			}
			if strings.TrimSpace(addPath) == "" {
				return errors.New("--path is required")
			}
			cm, err := drop.NormalizeConflictMode(addConflict)
			if err != nil {
				return err
			}
			cfg, err := config.Load(*cfgPathPtr)
			if err != nil {
				cfg = config.DefaultConfig()
			}
			maxV := addMaxVersions
			if maxV == 0 {
				maxV = drop.DefaultBackupMaxVersions
			}
			task := config.BackupTaskConfig{
				Name:         name,
				LocalPath:    filepath.Clean(strings.TrimSpace(addPath)),
				Target:       strings.TrimSpace(addTarget),
				ConflictMode: cm,
				MaxVersions:  maxV,
				IgnoreGit:    addIgnoreGit,
				ExtraIgnores: addExtraIgnores,
			}
			replaced := false
			for i := range cfg.Backups {
				if cfg.Backups[i].Name == name {
					cfg.Backups[i] = task
					replaced = true
					break
				}
			}
			if !replaced {
				cfg.Backups = append(cfg.Backups, task)
			}
			if err := config.Save(*cfgPathPtr, cfg); err != nil {
				return err
			}
			verb := "Added"
			if replaced {
				verb = "Updated"
			}
			targetLabel := task.Target
			if targetLabel == "" {
				targetLabel = "(default server)"
			}
			fmt.Printf("%s backup task %q (%s -> %s, conflict=%s, max_versions=%d)\n",
				verb, task.Name, task.LocalPath, targetLabel, task.ConflictMode, task.MaxVersions)
			return nil
		},
	}
	addCmd.Flags().StringVar(&addPath, "path", "", "local file or directory to back up")
	addCmd.Flags().StringVar(&addTarget, "to", "", "target peer name, URL, or tailcat:// address (empty = default server)")
	addCmd.Flags().StringVar(&addConflict, "conflict", drop.ConflictKeepVersions, "on modified file: keep_versions | overwrite | skip")
	addCmd.Flags().IntVar(&addMaxVersions, "max-versions", drop.DefaultBackupMaxVersions, "max archived versions per file (<0 unlimited)")
	addCmd.Flags().BoolVar(&addIgnoreGit, "ignore-git", true, "ignore .git directory during backup scan")
	addCmd.Flags().StringSliceVar(&addExtraIgnores, "extra-ignore", nil, "extra ignore patterns (repeatable or comma-separated)")
	backupCmd.AddCommand(addCmd)

	rmCmd := &cobra.Command{
		Use:   "remove <name>",
		Short: "Remove a configured backup task (does not delete remote data)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(*cfgPathPtr)
			if err != nil {
				return err
			}
			target := strings.TrimSpace(args[0])
			next := make([]config.BackupTaskConfig, 0, len(cfg.Backups))
			found := false
			for _, b := range cfg.Backups {
				if b.Name == target {
					found = true
					continue
				}
				next = append(next, b)
			}
			if !found {
				return fmt.Errorf("backup task %q not found", target)
			}
			cfg.Backups = next
			if err := config.Save(*cfgPathPtr, cfg); err != nil {
				return err
			}
			fmt.Printf("Removed backup task %q\n", target)
			return nil
		},
	}
	backupCmd.AddCommand(rmCmd)

	var (
		runPath         string
		runTarget       string
		runName         string
		runConflict     string
		runMaxVersions  int
		runIgnoreGit    bool
		runExtraIgnores []string
		runFullCheck    bool
		runJSON         bool
	)
	runCmd := &cobra.Command{
		Use:   "run [task-name]",
		Short: "Run an incremental backup task (by saved name or ad-hoc --path + --to)",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(*cfgPathPtr)
			if err != nil {
				cfg = config.DefaultConfig()
			}
			var task config.BackupTaskConfig
			if len(args) == 1 {
				found, ferr := cfg.FindBackup(args[0])
				if ferr != nil {
					return ferr
				}
				task = *found
				if cmd.Flags().Changed("to") {
					task.Target = strings.TrimSpace(runTarget)
				}
				if cmd.Flags().Changed("conflict") {
					task.ConflictMode = runConflict
				}
				if cmd.Flags().Changed("max-versions") {
					task.MaxVersions = runMaxVersions
				}
			} else {
				if strings.TrimSpace(runPath) == "" {
					return errors.New("specify a saved <task-name> or pass --path for an ad-hoc backup")
				}
				name := strings.TrimSpace(runName)
				if name == "" {
					name = filepath.Base(filepath.Clean(runPath))
				}
				task = config.BackupTaskConfig{
					Name:         name,
					LocalPath:    strings.TrimSpace(runPath),
					Target:       strings.TrimSpace(runTarget),
					ConflictMode: runConflict,
					MaxVersions:  runMaxVersions,
					IgnoreGit:    runIgnoreGit,
					ExtraIgnores: runExtraIgnores,
				}
			}

			ctx, stop := signalContext()
			defer stop()

			summary, err := remote.RunBackup(ctx, cfg, remote.BackupRunOptions{
				Task:      task,
				FullCheck: runFullCheck,
			})
			if runJSON {
				payload := map[string]any{"ok": err == nil, "summary": summary}
				if err != nil {
					payload["error"] = err.Error()
				}
				b, _ := json.MarshalIndent(payload, "", "  ")
				fmt.Println(string(b))
				return err
			}
			if err != nil {
				return err
			}
			route := summary.ConnSummary
			if route == "" {
				route = summary.RouteKind
			}
			if route == "" {
				route = "local-skip"
			}
			fmt.Printf("Backup %q complete: scanned=%d uploaded=%d skipped_local=%d skipped_remote=%d bytes=%d route=%s scan=%dms total=%dms\n",
				summary.TaskName, summary.Scanned, summary.Uploaded, summary.SkippedLocal, summary.SkippedRemote,
				summary.BytesSent, route, summary.ScanMs, summary.ElapsedMs)
			return nil
		},
	}
	runCmd.Flags().StringVar(&runPath, "path", "", "ad-hoc local file or directory to back up")
	runCmd.Flags().StringVar(&runTarget, "to", "", "override or ad-hoc target peer name, URL, or tailcat:// address")
	runCmd.Flags().StringVar(&runName, "name", "", "remote task name for ad-hoc --path backup (defaults to folder basename)")
	runCmd.Flags().StringVar(&runConflict, "conflict", drop.ConflictKeepVersions, "conflict policy: keep_versions | overwrite | skip")
	runCmd.Flags().IntVar(&runMaxVersions, "max-versions", drop.DefaultBackupMaxVersions, "max archived versions per file (<0 unlimited)")
	runCmd.Flags().BoolVar(&runIgnoreGit, "ignore-git", true, "ignore .git directory (ad-hoc mode)")
	runCmd.Flags().StringSliceVar(&runExtraIgnores, "extra-ignore", nil, "extra ignore patterns (ad-hoc mode)")
	runCmd.Flags().BoolVar(&runFullCheck, "full-check", false, "ignore local index and reconcile against remote files")
	runCmd.Flags().BoolVar(&runJSON, "json", false, "output structured JSON summary (ideal for hooks/scripts)")
	backupCmd.AddCommand(runCmd)

	resolveTaskAndTarget := func(cfg *config.Config, args []string, explicitTarget, explicitTask string) (string, string, error) {
		target := strings.TrimSpace(explicitTarget)
		taskName := strings.TrimSpace(explicitTask)
		if len(args) == 1 {
			if b, err := cfg.FindBackup(args[0]); err == nil {
				if taskName == "" {
					taskName = b.Name
				}
				if target == "" {
					target = b.Target
				}
			} else if taskName == "" {
				taskName = strings.TrimSpace(args[0])
			}
		}
		if taskName == "" {
			return "", "", errors.New("specify a backup task name (positional arg or --task)")
		}
		return taskName, target, nil
	}

	var (
		verTarget string
		verTask   string
		verJSON   bool
	)
	versionsCmd := &cobra.Command{
		Use:   "versions [task-name]",
		Short: "List archived historical versions for a backup task on the remote peer",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(*cfgPathPtr)
			if err != nil {
				cfg = config.DefaultConfig()
			}
			taskName, target, err := resolveTaskAndTarget(cfg, args, verTarget, verTask)
			if err != nil {
				return err
			}
			ctx, stop := signalContext()
			defer stop()
			res, _, err := remote.ListBackupVersions(ctx, cfg, target, taskName)
			if err != nil {
				return err
			}
			if verJSON {
				b, _ := json.MarshalIndent(res, "", "  ")
				fmt.Println(string(b))
				return nil
			}
			if res.Count == 0 {
				fmt.Printf("Backup %q has no archived historical versions.\n", res.Task)
				return nil
			}
			fmt.Printf("Backup %q: %d archived version(s), %d bytes total\n", res.Task, res.Count, res.TotalBytes)
			for _, v := range res.Versions {
				fmt.Printf("- %-15s %10d B  %s  (%s)\n", v.Timestamp, v.Size, v.OrigRelPath, v.VersionPath)
			}
			return nil
		},
	}
	versionsCmd.Flags().StringVar(&verTarget, "to", "", "target peer name, URL, or tailcat:// address")
	versionsCmd.Flags().StringVar(&verTask, "task", "", "remote backup task name")
	versionsCmd.Flags().BoolVar(&verJSON, "json", false, "output as JSON")
	backupCmd.AddCommand(versionsCmd)

	var (
		pruneTarget   string
		pruneTask     string
		pruneKeepLast int
		pruneDays     int
		prunePaths    []string
		pruneAll      bool
		pruneJSON     bool
	)
	pruneCmd := &cobra.Command{
		Use:   "prune [task-name]",
		Short: "Prune archived historical versions on the remote peer",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(*cfgPathPtr)
			if err != nil {
				cfg = config.DefaultConfig()
			}
			taskName, target, err := resolveTaskAndTarget(cfg, args, pruneTarget, pruneTask)
			if err != nil {
				return err
			}
			if !pruneAll && pruneKeepLast <= 0 && pruneDays <= 0 && len(prunePaths) == 0 {
				return errors.New("specify at least one of --all, --keep-last, --older-than-days, or --path")
			}
			ctx, stop := signalContext()
			defer stop()
			res, _, err := remote.PruneBackupVersions(ctx, cfg, target, drop.BackupPruneRequest{
				Task:          taskName,
				Paths:         prunePaths,
				KeepLast:      pruneKeepLast,
				OlderThanDays: pruneDays,
				All:           pruneAll,
			})
			if err != nil {
				return err
			}
			if pruneJSON {
				b, _ := json.MarshalIndent(res, "", "  ")
				fmt.Println(string(b))
				return nil
			}
			fmt.Printf("Pruned %d archived version(s) for %q, freed %d bytes\n", res.Deleted, res.Task, res.FreedBytes)
			return nil
		},
	}
	pruneCmd.Flags().StringVar(&pruneTarget, "to", "", "target peer name, URL, or tailcat:// address")
	pruneCmd.Flags().StringVar(&pruneTask, "task", "", "remote backup task name")
	pruneCmd.Flags().IntVar(&pruneKeepLast, "keep-last", 0, "keep newest N archived versions per file")
	pruneCmd.Flags().IntVar(&pruneDays, "older-than-days", 0, "delete archived versions older than D days")
	pruneCmd.Flags().StringSliceVar(&prunePaths, "path", nil, "explicit version_path entries to delete")
	pruneCmd.Flags().BoolVar(&pruneAll, "all", false, "delete all archived historical versions")
	pruneCmd.Flags().BoolVar(&pruneJSON, "json", false, "output as JSON")
	backupCmd.AddCommand(pruneCmd)

	return backupCmd
}
