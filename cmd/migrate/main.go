package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
)

func main() {
	ctx := context.Background()

	if len(os.Args) < 3 {
		fmt.Printf("Usage: %s <sqlite_db> <badger_db> [flags]\n", os.Args[0])
		fmt.Println()
		fmt.Println("Flags:")
		fmt.Println("  --batch-size int      number of records written per durable batch (default 1000)")
		fmt.Println("  --on-conflict string  abort, overwrite or keep-target (default \"abort\")")
		fmt.Println("  --reset               discard saved progress and start over")
		fmt.Println("  --verify              only verify target against source; never write")
		fmt.Println("  -y                    skip the interactive confirmation")
		return
	}

	opts, err := parseFlags(os.Args[3:])
	if err != nil {
		fmt.Printf("Parse flags: %v\n", err)
		return
	}

	if !opts.Yes && !opts.VerifyOnly {
		if !confirm() {
			fmt.Println("Aborting...")
			return
		}
	}

	err = run(ctx, os.Args[1], os.Args[2], opts)
	if err != nil {
		fmt.Printf("Migration error: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, sqlitePath, badgerPath string, opts options) error {
	db, err := setupSqlite(ctx, sqlitePath)
	if err != nil {
		return fmt.Errorf("setup sqlite: %w", err)
	}
	defer db.Close()

	r, err := setupRepos(badgerPath)
	if err != nil {
		return fmt.Errorf("setup repos: %w", err)
	}
	defer r.p.Close()

	rep, err := runMigration(ctx, db, r, opts)
	if err != nil {
		return err
	}

	fmt.Printf("Verification passed: %s\n", rep)
	if !opts.VerifyOnly {
		fmt.Println("Migration complete.")
	}

	return nil
}

func confirm() bool {
	fmt.Println("Running a migration may overwrite the latest version of the file contents " +
		"if the badger database was not empty.")
	fmt.Println("Progress is saved after every batch; an interrupted run resumes on the next start.")

	fmt.Print("Are you sure you want to continue? [y/N] ")

	var choice string
	_, err := fmt.Scanln(&choice)
	if err != nil {
		slog.Error("Read confirmation", slog.Any("err", err))
		return false
	}

	switch choice {
	case "y", "Y", "yes", "Yes":
		return true
	default:
		return false
	}
}
