package main

import (
	"flag"
)

func parseFlags(args []string) (options, error) {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)

	var (
		opts      = defaultOptions()
		batchSize int
		policy    string
		reset     bool
		verify    bool
		yes       bool
	)
	fs.IntVar(&batchSize, "batch-size", opts.BatchSize,
		"number of records written per durable batch")
	fs.StringVar(&policy, "on-conflict", string(opts.Policy),
		"what to do when the target already holds source records: abort, overwrite or keep-target")
	fs.BoolVar(&reset, "reset", false,
		"discard saved migration progress and start over")
	fs.BoolVar(&verify, "verify", false,
		"only verify that the target matches the source, do not write")
	fs.BoolVar(&yes, "y", false, "skip the interactive confirmation")

	err := fs.Parse(args)
	if err != nil {
		return options{}, err
	}

	opts.BatchSize = batchSize
	opts.Policy, err = parsePolicy(policy)
	if err != nil {
		return options{}, err
	}
	opts.Reset = reset
	opts.VerifyOnly = verify
	opts.Yes = yes

	return opts, nil
}
