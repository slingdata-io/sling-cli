package filesys

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/slingdata-io/sling-cli/core/dbio"
	"github.com/slingdata-io/sling-cli/core/dbio/iop"
	"github.com/stretchr/testify/require"
)

func TestReadDataflowSelectFolders(t *testing.T) {
	for _, tt := range []struct {
		name   string
		format dbio.FileType
		body   string
		files  []string
		want   int
	}{
		{"csv folders", dbio.FileTypeCsv, "id,y\n1,2\n", []string{"2024/", "2026/"}, 2},
		{"csv file", dbio.FileTypeCsv, "id,y\n1,2\n", []string{"2024/a"}, 1},
		{"json folders", dbio.FileTypeJson, `[{"id":1,"y":2}]`, []string{"2024/", "2026/"}, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			for _, year := range []string{"2024", "2025", "2026"} {
				require.NoError(t, os.MkdirAll(filepath.Join(root, year), 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(root, year, "a"), []byte(tt.body), 0o644))
			}

			uri := "file://" + root + "/"
			files := []string{}
			for _, file := range tt.files {
				files = append(files, uri+file)
			}

			fs, err := NewFileSysClient(dbio.TypeFileLocal)
			require.NoError(t, err)
			df, err := fs.ReadDataflow(uri, iop.FileStreamConfig{Format: tt.format, FileSelect: files})
			require.NoError(t, err)
			data, err := df.Collect()
			require.NoError(t, err)
			require.Len(t, data.Rows, tt.want)
		})
	}
}
