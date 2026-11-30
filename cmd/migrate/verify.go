package main

import (
	"errors"
	"fmt"
	"sort"

	"github.com/glebziz/fs_db/internal/model"
)

type expectedKey struct {
	contentID string
	parent    string
	readable  bool
}

// report summarises the state of the target after migration or verification.
type report struct {
	SourceKeys      int64
	SourceReadable  int64
	SourceDeleted   int64
	TargetReadable  int64
	TargetDeleted   int64
	PreexistingKeys int64
	KeptByTarget    int64
}

func (r report) String() string {
	return fmt.Sprintf(
		"source keys: %d (readable %d, deleted %d); target readable %d, deleted %d; "+
			"pre-existing readable keys not in source: %d; kept by target: %d",
		r.SourceKeys, r.SourceReadable, r.SourceDeleted,
		r.TargetReadable, r.TargetDeleted, r.PreexistingKeys, r.KeptByTarget)
}

// verify re-reads the source snapshot and the live target and checks that every
// migrated key resolves to the intended content (or to a tombstone), and that
// every readable key has a content location. It fails with the first batch of
// inconsistencies it collects.
func (m *migrator) verify() (report, error) {
	files, err := m.t.fRepo.GetAll(m.ctx)
	if err != nil {
		return report{}, fmt.Errorf("load target files: %w", err)
	}

	contentFiles, err := m.t.cfRepo.GetAll(m.ctx)
	if err != nil {
		return report{}, fmt.Errorf("load target content files: %w", err)
	}

	parents := make(map[string]string, len(contentFiles))
	for _, cf := range contentFiles {
		parents[cf.Id] = cf.Parent
	}

	expected, err := m.expectedKeys()
	if err != nil {
		return report{}, err
	}

	v := verifier{
		strict:   m.opts.Policy != policyKeepTarget,
		parents:  parents,
		expected: expected,
		target:   latestByKey(files),
	}
	rep := v.check()

	if len(v.errs) > 0 {
		const maxReported = 10

		shown := v.errs
		if len(shown) > maxReported {
			shown = shown[:maxReported]
		}

		return rep, fmt.Errorf("%w with %d problem(s): %w",
			errVerifyFailed, len(v.errs), errors.Join(shown...))
	}

	return rep, nil
}

type verifier struct {
	strict   bool
	parents  map[string]string
	expected map[string]expectedKey
	target   map[string]model.File

	errs []error
	rep  report
}

func (v *verifier) check() report {
	v.rep.SourceKeys = int64(len(v.expected))

	for key, exp := range v.expected {
		v.checkKey(key, exp)
	}

	v.rep.PreexistingKeys = int64(len(extraReadableKeys(v.target, v.parents, v.expected)))

	return v.rep
}

func (v *verifier) checkKey(key string, exp expectedKey) {
	if exp.readable {
		v.rep.SourceReadable++
	} else {
		v.rep.SourceDeleted++
	}

	tf, ok := v.target[key]
	if exp.readable {
		v.checkReadable(key, exp, tf, ok)
		return
	}

	v.checkDeleted(key, tf, ok)
}

func (v *verifier) checkReadable(key string, exp expectedKey, tf model.File, ok bool) {
	if !ok {
		v.failf(errKeyMissing, "key %q: missing in target", key)
		return
	}

	parent, hasContent := v.parents[tf.ContentId]
	if !hasContent {
		v.rep.TargetDeleted++
		v.failf(errKeyNotReadable, "key %q: readable in source but not in target", key)

		return
	}

	v.rep.TargetReadable++
	if tf.ContentId != exp.contentID {
		if v.strict {
			v.failf(errKeyContentID, "key %q: content id %q, want %q", key, tf.ContentId, exp.contentID)
		} else {
			// The target already owned this key and keep-target left it alone.
			v.rep.KeptByTarget++
		}

		return
	}

	// Under keep-target a pre-existing content location is authoritative.
	if v.strict && parent != exp.parent {
		v.failf(errKeyParent, "key %q: content parent %q, want %q", key, parent, exp.parent)
	}
}

func (v *verifier) checkDeleted(key string, tf model.File, ok bool) {
	if !ok {
		v.rep.TargetDeleted++
		return
	}

	if _, hasContent := v.parents[tf.ContentId]; !hasContent {
		v.rep.TargetDeleted++
		return
	}

	v.rep.TargetReadable++
	if v.strict {
		v.failf(errKeyDeleted, "key %q: deleted in source but readable in target", key)
	} else {
		v.rep.KeptByTarget++
	}
}

func (v *verifier) failf(sentinel error, format string, args ...any) {
	v.errs = append(v.errs, fmt.Errorf("%w: %s", sentinel, fmt.Sprintf(format, args...)))
}

// extraReadableKeys returns readable target keys that the source does not know
// about. These come from data that already existed in the target and are never
// deleted by the migration.
func extraReadableKeys(
	latest map[string]model.File, parents map[string]string, expected map[string]expectedKey,
) []string {
	extras := make([]string, 0)
	for key, f := range latest {
		if _, ok := expected[key]; ok {
			continue
		}

		if _, ok := parents[f.ContentId]; ok {
			extras = append(extras, key)
		}
	}
	sort.Strings(extras)

	return extras
}

func latestByKey(files []model.File) map[string]model.File {
	latest := make(map[string]model.File, len(files))
	for _, f := range files {
		cur, ok := latest[f.Key]
		if !ok || f.Seq.After(cur.Seq) {
			latest[f.Key] = f
		}
	}

	return latest
}

// expectedKeys derives the intended target state for every source key from the
// latest-row snapshot, resolving which keys are readable.
func (m *migrator) expectedKeys() (map[string]expectedKey, error) {
	expected := make(map[string]expectedKey)

	err := m.scanFileRows(func(rows []fileRow) {
		for _, row := range rows {
			expected[row.key] = m.expectedKey(row)
		}
	})
	if err != nil {
		return nil, err
	}

	return expected, nil
}

func (m *migrator) expectedKey(row fileRow) expectedKey {
	if row.contentID.Valid {
		if parent, ok := m.contentParents[row.contentID.String]; ok {
			return expectedKey{
				contentID: row.contentID.String,
				parent:    parent,
				readable:  true,
			}
		}
	}

	return expectedKey{}
}
