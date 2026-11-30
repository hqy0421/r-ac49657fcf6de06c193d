package main

import "errors"

// Sentinel errors keep the diagnostic detail in the wrapped message while
// satisfying static error analysis.
var (
	errUnsupportedStateVersion = errors.New("unsupported migration state version")
	errSourceChanged           = errors.New("source database changed since the previous run")
	errNoState                 = errors.New("no migration state in target")
	errIncompleteMigration     = errors.New("migration is incomplete")
	errDuplicateContentID      = errors.New("source content id is referenced by several latest keys")
	errTargetConflict          = errors.New("target already contains source records")
	errVerifyFailed            = errors.New("target verification failed")
	errKeyMissing              = errors.New("key missing in target")
	errKeyNotReadable          = errors.New("key readable in source but not in target")
	errKeyContentID            = errors.New("key has unexpected content id")
	errKeyParent               = errors.New("key has unexpected content parent")
	errKeyDeleted              = errors.New("key deleted in source but readable in target")
	errUnknownPolicy           = errors.New("unknown conflict policy")
)
