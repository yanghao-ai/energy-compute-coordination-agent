package sources

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"path"
)

func publishFile(root *os.Root, name string, raw []byte) error {
	verify := func() error {
		var existing, expected any
		if _, err := readJSON(root, name, &existing); err != nil {
			return err
		}
		if err := json.Unmarshal(raw, &expected); err != nil {
			return err
		}
		a, err := json.Marshal(existing)
		if err != nil {
			return err
		}
		b, err := json.Marshal(expected)
		if err != nil || !bytes.Equal(a, b) {
			return fmt.Errorf("existing lifecycle file has another immutable owner/content")
		}
		return nil
	}
	if err := verify(); err == nil {
		return nil
	} else if !os.IsNotExist(err) {
		return err
	}
	temporary := path.Join(path.Dir(name), "meter-"+rand.Text()+".tmp")
	handle, err := root.OpenFile(temporary, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer root.Remove(temporary) //nolint:errcheck
	if _, err := handle.Write(raw); err != nil {
		_ = handle.Close()
		return err
	}
	if err := handle.Sync(); err != nil {
		_ = handle.Close()
		return err
	}
	if err := handle.Close(); err != nil {
		return err
	}
	if err := root.Link(temporary, name); err != nil {
		if !os.IsExist(err) {
			return err
		}
		return verify()
	}
	directory, err := root.Open(path.Dir(name))
	if err != nil {
		return err
	}
	defer directory.Close() //nolint:errcheck
	return directory.Sync()
}
