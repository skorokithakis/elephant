package main

import (
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/skorokithakis/elephant/internal/operator"
)

func runKeygen(args []string, output io.Writer) error {
	flags := flag.NewFlagSet("keygen", flag.ContinueOnError)
	privatePath := flags.String("private", "", "path for the new private key file (created with mode 0600)")
	flags.Usage = func() {
		fmt.Fprintln(flags.Output(), "Usage: elephant keygen -private PATH")
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("keygen takes no positional arguments")
	}
	if *privatePath == "" {
		return errors.New("private key path is required")
	}
	publicKey, privateKey, err := operator.GenerateKeyPair()
	if err != nil {
		return err
	}
	if err := operator.WritePrivateKeyFile(*privatePath, privateKey); err != nil {
		return err
	}
	fmt.Fprintln(output, operator.EncodePublicKey(publicKey))
	return nil
}
