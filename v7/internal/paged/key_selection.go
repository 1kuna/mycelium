package paged

import (
	"bytes"
	"io"
	"sync"
)

// KeySelection is a disposable index for a sparse set inside a key range.
// Unchanged directory pages that contain no matching keys can be skipped
// across publications. It never caches the selected records' values.
type KeySelection struct {
	first, last Key
	match       func(Key) bool
	mu          sync.Mutex
	empty       map[pageRef]struct{}
	root        Root
	keys        []Key
}

func NewKeySelection(first, last Key, match func(Key) bool) *KeySelection {
	return &KeySelection{first: first, last: last, match: match, empty: make(map[pageRef]struct{})}
}

func (s *KeySelection) Each(v *View, visit func(Key) error) error {
	keys, err := s.selectKeys(v)
	if err != nil {
		return err
	}
	for _, key := range keys {
		if err := visit(key); err != nil {
			return err
		}
	}
	return nil
}

func (s *KeySelection) selectKeys(v *View) ([]Key, error) {
	root := v.Root()
	s.mu.Lock()
	cached, keys := s.root == root, s.keys
	s.mu.Unlock()
	if cached {
		return keys, nil
	}
	var err error
	if v.gen.id < 0 {
		keys, err = s.selectPacked(v)
	} else {
		keys, err = s.selectSeed(v)
	}
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.root, s.keys = root, keys
	s.mu.Unlock()
	return keys, nil
}

func (s *KeySelection) selectPacked(v *View) ([]Key, error) {
	d := directory{v.ctx, v.sql(), v.gen.id, primary}
	root, err := d.root()
	if err != nil {
		return nil, err
	}
	first, last := s.first.bytes(), s.last.bytes()
	var keys []Key
	var walk func(pageRef, int) error
	walk = func(ref pageRef, depth int) error {
		if ref.ID == 0 || bytes.Compare(ref.High[:keyWidth], first) < 0 || bytes.Compare(ref.Low[:keyWidth], last) > 0 {
			return nil
		}
		if depth > 2*keyWidth {
			return ErrCorrupt
		}
		s.mu.Lock()
		_, empty := s.empty[ref]
		s.mu.Unlock()
		if empty {
			return nil
		}
		node, err := d.readPage(ref)
		if err != nil {
			return err
		}
		before := len(keys)
		for _, child := range node.children {
			if err := walk(child, depth+1); err != nil {
				return err
			}
		}
		width := primary.width()
		if len(node.data)%width != 0 {
			return ErrCorrupt
		}
		for data := node.data; len(data) > 0; data = data[width:] {
			raw := data[:keyWidth]
			if bytes.Compare(raw, first) < 0 || bytes.Compare(raw, last) > 0 {
				continue
			}
			record, _, err := decodeIndexRecord(data)
			if _, err := v.meterRecord(record, err); err != nil {
				return err
			}
			if s.match(record.Key) {
				keys = append(keys, record.Key)
			}
		}
		if len(keys) == before {
			s.mu.Lock()
			// Bound memory even if unrelated publications replace these pages.
			if len(s.empty) >= 4096 {
				clear(s.empty)
			}
			s.empty[ref] = struct{}{}
			s.mu.Unlock()
		}
		return nil
	}
	err = walk(root, 0)
	return keys, err
}

// A restored or converted seed retains its original directory until the
// first indexed decision publishes.
func (s *KeySelection) selectSeed(v *View) ([]Key, error) {
	var keys []Key
	last := s.last.bytes()
	record, err := v.Seek(s.first)
	for err == nil && bytes.Compare(record.Key.bytes(), last) <= 0 {
		if s.match(record.Key) {
			keys = append(keys, record.Key)
		}
		record, err = v.Next(record.Key)
	}
	if err == io.EOF {
		err = nil
	}
	return keys, err
}
