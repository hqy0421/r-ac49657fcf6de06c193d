package main

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"

	"github.com/google/uuid"

	"github.com/glebziz/fs_db/internal/model"
	"github.com/glebziz/fs_db/internal/model/sequence"
)

const (
	defaultBatchSize = 1_000
	conflictSample   = 5
)

type conflictPolicy string

const (
	// policyAbort refuses to continue when the target already holds a record for
	// any source key. This is the safe default for a non-empty target.
	policyAbort conflictPolicy = "abort"

	// policyOverwrite lets the source win: overlapping keys get a new record with
	// a higher sequence, earlier target records for the same key stop being the
	// latest version.
	policyOverwrite conflictPolicy = "overwrite"

	// policyKeepTarget lets the target win: overlapping keys are left untouched.
	policyKeepTarget conflictPolicy = "keep-target"
)

func parsePolicy(s string) (conflictPolicy, error) {
	switch conflictPolicy(s) {
	case policyAbort, policyOverwrite, policyKeepTarget:
		return conflictPolicy(s), nil
	default:
		return "", fmt.Errorf("%w %q (want %q, %q or %q)",
			errUnknownPolicy, s, policyAbort, policyOverwrite, policyKeepTarget)
	}
}

type options struct {
	BatchSize  int
	Policy     conflictPolicy
	Reset      bool
	VerifyOnly bool
	Yes        bool
}

func defaultOptions() options {
	return options{
		BatchSize: defaultBatchSize,
		Policy:    policyAbort,
	}
}

// migrator moves the latest main-transaction key state and the content
// locations it references from the legacy SQLite database into Badger.
//
// Every batch writes all of its records together with the migrated watermark in
// a single Badger transaction. A crash leaves the watermark at the last fully
// written batch, so a restart resumes instead of re-covering confirmed batches.
type migrator struct {
	ctx  context.Context
	src  *source
	t    *target
	opts options

	state migrationState

	// contentParents is the set of content ids present in the source
	// content_file table together with their parent directory. A latest key is
	// readable only if its content id is in this set.
	contentParents map[string]string

	// existing is only populated when it is needed to resolve conflicts or to
	// honour the keep-target policy.
	existing targetSnapshot
}

func runMigration(ctx context.Context, db *sql.DB, r repos, opts options) (report, error) {
	if opts.BatchSize <= 0 {
		opts.BatchSize = defaultBatchSize
	}

	src, err := openSource(ctx, db)
	if err != nil {
		return report{}, err
	}
	defer src.Close()

	m := &migrator{
		ctx:  ctx,
		src:  src,
		t:    &target{p: r.p, fRepo: r.fRepo, cfRepo: r.cfRepo},
		opts: opts,
	}

	rep, err := m.run()
	if err != nil {
		return report{}, err
	}

	return rep, nil
}

func (m *migrator) run() (report, error) { //nolint:cyclop // linear setup sequence
	totals, err := m.prepareSource()
	if err != nil {
		return report{}, err
	}

	state, found, err := loadState(m.ctx, m.t.p)
	if err != nil {
		return report{}, err
	}

	found, err = m.resolveState(state, found, totals.fingerprint)
	if err != nil {
		return report{}, err
	}

	if found && (state.Completed || m.opts.VerifyOnly) {
		return m.verifyExisting(state)
	}

	if !found && m.opts.VerifyOnly {
		return report{}, errNoState
	}

	if found {
		if err = m.resume(state); err != nil {
			return report{}, err
		}
	} else if err = m.start(totals); err != nil {
		return report{}, err
	}

	slog.Info("Migrating content locations",
		"done", m.state.ContentsDone, "total", m.state.ContentsTotal)
	if err = m.migrateContents(); err != nil {
		return report{}, err
	}

	slog.Info("Migrating keys",
		"done", m.state.FilesDone, "total", m.state.FilesTotal)
	if err = m.migrateFiles(); err != nil {
		return report{}, err
	}

	m.state.Completed = true
	err = m.t.p.RunTransaction(m.ctx, func(ctx context.Context) error {
		return saveState(ctx, m.t.p, m.state)
	})
	if err != nil {
		return report{}, fmt.Errorf("mark completed: %w", err)
	}

	return m.verify()
}

// sourceTotals holds the snapshot sizes and the source fingerprint taken at the
// start of a run.
type sourceTotals struct {
	fingerprint   string
	filesTotal    int64
	contentsTotal int64
}

func (m *migrator) prepareSource() (sourceTotals, error) {
	fingerprint, err := m.src.Fingerprint(m.ctx)
	if err != nil {
		return sourceTotals{}, err
	}

	filesTotal, err := m.src.buildFileSnapshot(m.ctx)
	if err != nil {
		return sourceTotals{}, err
	}

	dupID, err := m.src.DuplicateContentID(m.ctx)
	if err != nil {
		return sourceTotals{}, err
	}
	if dupID != "" {
		return sourceTotals{}, fmt.Errorf(
			"%w: %q; Badger addresses file records by content id, so migrating them would lose keys",
			errDuplicateContentID, dupID)
	}

	contentsTotal, err := m.src.buildContentSnapshot(m.ctx)
	if err != nil {
		return sourceTotals{}, err
	}

	m.contentParents, err = m.src.contentParentsAll(m.ctx)
	if err != nil {
		return sourceTotals{}, err
	}

	return sourceTotals{
		fingerprint:   fingerprint,
		filesTotal:    filesTotal,
		contentsTotal: contentsTotal,
	}, nil
}

// resolveState decides whether an existing migration state can be resumed. It
// returns whether the state should still be used after the decision.
func (m *migrator) resolveState(
	state migrationState, found bool, fingerprint string,
) (bool, error) {
	if !found {
		return false, nil
	}

	if m.opts.Reset {
		slog.Warn("Discarding saved migration state", "source", state.Source)

		return false, nil
	}

	if state.Source == fingerprint {
		return true, nil
	}

	switch {
	case m.opts.VerifyOnly:
		// Verification is read-only, so it may compare against a source that
		// moved on; report differences instead of refusing.
		slog.Warn("Source database changed since the migration ran",
			"old", state.Source, "new", fingerprint)

		return true, nil
	default:
		return false, fmt.Errorf(
			"%w (%s -> %s); rerun with --reset to start over",
			errSourceChanged, state.Source, fingerprint)
	}
}

func (m *migrator) verifyExisting(state migrationState) (report, error) {
	m.opts.Policy = conflictPolicy(state.Policy)

	if state.FilesDone < state.FilesTotal || state.ContentsDone < state.ContentsTotal {
		return report{}, fmt.Errorf(
			"%w (%d/%d keys, %d/%d content locations); rerun without --verify to finish it",
			errIncompleteMigration,
			state.FilesDone, state.FilesTotal, state.ContentsDone, state.ContentsTotal)
	}

	slog.Info("Verifying target against source", "policy", state.Policy)

	return m.verify()
}

func (m *migrator) start(totals sourceTotals) error {
	existing, err := loadTargetSnapshot(m.ctx, m.t)
	if err != nil {
		return err
	}
	m.existing = existing

	if m.opts.Policy == policyAbort {
		err = m.checkConflicts()
		if err != nil {
			return err
		}
	}

	m.state = migrationState{
		Version:       stateVersion,
		Source:        totals.fingerprint,
		Policy:        string(m.opts.Policy),
		FilesTotal:    totals.filesTotal,
		ContentsTotal: totals.contentsTotal,
		MaxSeq:        m.existing.maxSeq,
	}
	m.state.storeSeq()

	err = saveState(m.ctx, m.t.p, m.state)
	if err != nil {
		return fmt.Errorf("save initial state: %w", err)
	}

	return nil
}

func (m *migrator) resume(state migrationState) error {
	if state.Policy != string(m.opts.Policy) {
		slog.Warn("Resuming with the conflict policy recorded in the target",
			"recorded", state.Policy, "requested", m.opts.Policy)
		m.opts.Policy = conflictPolicy(state.Policy)
	}

	m.state = state
	m.state.storeSeq()

	if m.opts.Policy == policyKeepTarget {
		existing, err := loadTargetSnapshot(m.ctx, m.t)
		if err != nil {
			return err
		}
		m.existing = existing
	}

	slog.Info("Resuming interrupted migration",
		"files", state.FilesDone, "contents", state.ContentsDone)

	return nil
}

func (m *migrator) migrateContents() error {
	for m.state.ContentsDone < m.state.ContentsTotal {
		if err := m.ctx.Err(); err != nil {
			return fmt.Errorf("content migration cancelled: %w", err)
		}

		rows, err := m.src.contentBatch(m.ctx, m.state.ContentsDone, m.opts.BatchSize)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return fmt.Errorf("%w: contents %d/%d",
				errIncompleteMigration, m.state.ContentsDone, m.state.ContentsTotal)
		}

		err = m.applyContentBatch(rows)
		if err != nil {
			return err
		}
	}

	return nil
}

func (m *migrator) applyContentBatch(rows []contentRow) error {
	return m.t.p.RunTransaction(m.ctx, func(ctx context.Context) error {
		for _, row := range rows {
			if m.skipContent(row) {
				continue
			}

			err := m.t.cfRepo.Store(ctx, model.ContentFile{
				Id:     row.id,
				Parent: row.parent,
			})
			if err != nil {
				return fmt.Errorf("store content file %s: %w", row.id, err)
			}
		}

		m.state.ContentsDone = rows[len(rows)-1].seq

		return saveState(ctx, m.t.p, m.state)
	})
}

func (m *migrator) skipContent(row contentRow) bool {
	if m.opts.Policy != policyKeepTarget {
		return false
	}

	// keep-target: if the target already knows this content id, its location wins.
	_, ok := m.existing.content[row.id]
	return ok
}

func (m *migrator) migrateFiles() error {
	for m.state.FilesDone < m.state.FilesTotal {
		if err := m.ctx.Err(); err != nil {
			return fmt.Errorf("file migration cancelled: %w", err)
		}

		rows, err := m.src.fileBatch(m.ctx, m.state.FilesDone, m.opts.BatchSize)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return fmt.Errorf("%w: files %d/%d",
				errIncompleteMigration, m.state.FilesDone, m.state.FilesTotal)
		}

		err = m.applyFileBatch(rows)
		if err != nil {
			return err
		}
	}

	return nil
}

func (m *migrator) applyFileBatch(rows []fileRow) error {
	return m.t.p.RunTransaction(m.ctx, func(ctx context.Context) error {
		for _, row := range rows {
			f, ok := m.fileRecord(row)
			if !ok {
				continue
			}

			seq := sequence.Next()
			f.Seq = seq
			m.state.MaxSeq = uint64(seq)

			err := m.t.fRepo.Set(ctx, f)
			if err != nil {
				return fmt.Errorf("set file %q: %w", row.key, err)
			}
		}

		m.state.FilesDone = rows[len(rows)-1].seq

		return saveState(ctx, m.t.p, m.state)
	})
}

// fileRecord maps one latest source row to a Badger file record.
//
// The Badger file repository addresses a record by its content id, so a
// downloadable key and its content id must be unique per key. Duplicate latest
// content ids are rejected before this point; see DuplicateContentID.
//
// The second result is false when the keep-target policy must leave the key
// untouched. A row whose content id is missing, or that points at a content id
// with no content_file entry, becomes a tombstone: the record has a content id
// but no content location, so reads and key listings treat it as deleted.
func (m *migrator) fileRecord(row fileRow) (model.File, bool) {
	if m.opts.Policy == policyKeepTarget {
		if _, ok := m.existing.files[row.key]; ok {
			return model.File{}, false
		}
	}

	f := model.File{
		Key:  row.key,
		TxId: model.MainTxId,
	}

	if row.contentID.Valid {
		if _, err := uuid.Parse(row.contentID.String); err == nil {
			if _, ok := m.contentParents[row.contentID.String]; ok {
				f.ContentId = row.contentID.String
				return f, true
			}
		}
	}

	f.ContentId = tombstoneID(row.key)
	return f, true
}

// tombstoneID returns a deterministic content id that has no content_file
// record. It is stable across restarts so re-processing a batch is idempotent.
func tombstoneID(key string) string {
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte("fs_db/deleted/"+key)).String()
}

func (m *migrator) checkConflicts() error {
	var (
		keys      []string
		contentID []string
	)

	err := m.scanFileRows(func(rows []fileRow) {
		for _, row := range rows {
			if _, ok := m.existing.files[row.key]; ok {
				keys = append(keys, row.key)
			}
		}
	})
	if err != nil {
		return err
	}

	err = m.scanContentRows(func(rows []contentRow) {
		for _, row := range rows {
			if parent, ok := m.existing.content[row.id]; ok && parent != row.parent {
				contentID = append(contentID, row.id)
			}
		}
	})
	if err != nil {
		return err
	}

	if len(keys) == 0 && len(contentID) == 0 {
		return nil
	}

	return fmt.Errorf(
		"%w (%d keys, %d content locations conflict, e.g. keys %v); "+
			"choose --on-conflict=%s or --on-conflict=%s, or run against an empty target",
		errTargetConflict, len(keys), len(contentID), sample(keys, conflictSample),
		policyOverwrite, policyKeepTarget)
}

func (m *migrator) scanFileRows(fn func(rows []fileRow)) error { //nolint:cyclop
	for after := int64(0); ; {
		rows, err := m.src.fileBatch(m.ctx, after, m.opts.BatchSize)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}

		fn(rows)
		after = rows[len(rows)-1].seq
	}
}

func (m *migrator) scanContentRows(fn func(rows []contentRow)) error { //nolint:cyclop
	for after := int64(0); ; {
		rows, err := m.src.contentBatch(m.ctx, after, m.opts.BatchSize)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}

		fn(rows)
		after = rows[len(rows)-1].seq
	}
}

func sample(items []string, n int) []string {
	if len(items) <= n {
		return items
	}

	return items[:n]
}

// storeSeq keeps the global sequence at least as high as everything already in
// the target, so freshly written records are the latest version of their key.
func (s *migrationState) storeSeq() {
	sequence.Set(sequence.Seq(s.MaxSeq))
}
