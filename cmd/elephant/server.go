package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/skorokithakis/elephant/internal/operator"
	"github.com/skorokithakis/elephant/internal/server"
)

const (
	defaultHTTPListenAddress = "127.0.0.1:8080"
	defaultBitTorrentListen  = ":6881"
	defaultPollInterval      = 5 * time.Minute
)

func runServer(args []string) error {
	flags := flag.NewFlagSet("server", flag.ContinueOnError)
	cataloguePath := flags.String("catalogue", "", "SQLite catalogue path")
	seedDir := flags.String("seed", "", "seed directory")
	torrentDir := flags.String("torrents", "", "directory for .torrent files")
	publicKeyValue := flags.String("public-key", "", "operator Ed25519 public key in hexadecimal")
	httpListenAddress := flags.String("http-listen", defaultHTTPListenAddress, "HTTP listen address for the reverse proxy")
	bittorrentListenAddress := flags.String("bittorrent-listen", defaultBitTorrentListen, "BitTorrent listen address")
	pollInterval := flags.Duration("poll-interval", defaultPollInterval, "client poll interval")
	flags.Usage = func() {
		fmt.Fprintln(flags.Output(), "Usage: elephant server [flags]")
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("server takes no positional arguments")
	}
	if *publicKeyValue == "" {
		return errors.New("operator public key is required")
	}
	publicKey, err := operator.ParsePublicKey(*publicKeyValue)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return server.Run(ctx, server.Options{
		CataloguePath:           *cataloguePath,
		SeedDir:                 *seedDir,
		TorrentDir:              *torrentDir,
		HTTPListenAddress:       *httpListenAddress,
		BitTorrentListenAddress: *bittorrentListenAddress,
		PublicKey:               publicKey,
		PollInterval:            *pollInterval,
	})
}
