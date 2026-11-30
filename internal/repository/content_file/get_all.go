package file

import (
	"context"
	"fmt"

	"github.com/glebziz/fs_db/internal/model"
)

const keyPrefix = "fileContent/"

func (r *Repo) GetAll(ctx context.Context) ([]model.ContentFile, error) {
	items, err := r.p.DB(ctx).GetAll(r.key(""))
	if err != nil {
		return nil, fmt.Errorf("db get all: %w", err)
	}

	files := make([]model.ContentFile, 0, len(items))
	for _, item := range items {
		if len(item.Key) <= len(keyPrefix) {
			continue
		}

		files = append(files, model.ContentFile{
			Id:     string(item.Key[len(keyPrefix):]),
			Parent: string(item.Value),
		})
	}

	return files, nil
}
