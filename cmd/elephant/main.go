package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"

	"github.com/skorokithakis/elephant/internal/catalogue"
	"github.com/skorokithakis/elephant/internal/ingest"
)

const (
	defaultSizeCap int64 = 10_000_000_000
	defaultFileCap       = 10_000
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "elephant:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: elephant <ingest|server|client|keygen> [flags]")
	}
	switch args[0] {
	case "ingest":
		return runIngest(args[1:])
	case "server":
		return runServer(args[1:])
	case "client":
		return runClient(args[1:])
	case "keygen":
		return runKeygen(args[1:], os.Stdout)
	default:
		return fmt.Errorf("unknown command %q (usage: elephant <ingest|server|client|keygen> [flags])", args[0])
	}
}

func runIngest(args []string) error {
	flags := flag.NewFlagSet("ingest", flag.ContinueOnError)
	collection := flags.String("collection", "", "collection name")
	cataloguePath := flags.String("catalogue", "", "SQLite catalogue path")
	seedDir := flags.String("seed", "", "seed directory")
	torrentDir := flags.String("torrents", "", "directory for .torrent files")
	trackerURL := flags.String("tracker", "", "operator tracker announce URL")
	sizeCap := flags.Int64("size-cap", defaultSizeCap, "maximum dataset size in bytes, including manifest bytes; an oversized single file becomes its own dataset")
	fileCap := flags.Int("file-cap", defaultFileCap, "maximum files per dataset")
	flags.Usage = func() {
		fmt.Fprintln(flags.Output(), "Usage: elephant ingest [flags] SOURCE_DIR")
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 1 {
		return errors.New("ingest needs exactly one source directory")
	}
	sourceDir := flags.Arg(0)
	if *collection == "" {
		return errors.New("collection is required")
	}
	if *cataloguePath == "" {
		return errors.New("catalogue is required")
	}
	if *seedDir == "" {
		return errors.New("seed directory is required")
	}
	if *torrentDir == "" {
		return errors.New("torrent directory is required")
	}
	if err := validateTrackerURL(*trackerURL); err != nil {
		return err
	}
	outputs := []struct {
		name string
		path string
	}{
		{name: "catalogue", path: *cataloguePath},
		{name: "seed directory", path: *seedDir},
		{name: "torrent directory", path: *torrentDir},
	}
	for _, output := range outputs {
		if err := ingest.EnsureOutsideSource(sourceDir, output.path); err != nil {
			return fmt.Errorf("invalid %s: %w", output.name, err)
		}
	}

	store, err := catalogue.Open(*cataloguePath)
	if err != nil {
		return err
	}
	defer store.Close()

	result, err := ingest.Run(context.Background(), store, ingest.Options{
		SourceDir:  sourceDir,
		SeedDir:    *seedDir,
		TorrentDir: *torrentDir,
		Collection: *collection,
		TrackerURL: *trackerURL,
		SizeCap:    *sizeCap,
		FileCap:    *fileCap,
	})
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stdout, "ingested %d datasets, skipped %d files\n", len(result.Datasets), result.Skipped)
	for _, dataset := range result.Datasets {
		fmt.Fprintf(os.Stdout, "%s %s\n", dataset.Name, dataset.InfoHash)
	}
	return nil
}

func validateTrackerURL(raw string) error {
	if raw == "" {
		return errors.New("tracker URL is required")
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid tracker URL: %w", err)
	}
	if parsed.Scheme == "" || parsed.Host == "" {
		return fmt.Errorf("invalid tracker URL %q", raw)
	}
	return nil
}
