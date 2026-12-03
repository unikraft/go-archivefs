// SPDX-License-Identifier: MPL-2.0
/*
 * Copyright (C) 2026 Unikraft GmbH.
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */

package erofs

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"slices"
	"strings"

	"github.com/unikraft/go-archivefs"
)

// ErrNotStreamable is returned when an image can't be read in one forward
// pass: when an entry needs bytes that the stream already passed, or more
// buffer than the limit of the Reader.
var ErrNotStreamable = errors.New("erofs: image is not streamable")

// DefaultMaxBuffer is the buffer limit of a Reader without WithMaxBuffer.
const DefaultMaxBuffer = 64 << 20

// Header is an entry of an image that Reader.Next returns.
type Header struct {
	// Name is the slash-separated path of the entry, "." for the root.
	Name string

	// Linkname is the target of a symbolic link.
	Linkname string

	// HardLink is the Name of the first entry with the same inode, if this
	// entry is not the first one. Such an entry has no data.
	HardLink string

	Inode Inode
}

// extent is a range of the image that a stream holds.
type extent struct {
	off  int64
	data []byte
}

// stream gives the Image functions an io.ReaderAt over a forward-only
// reader. It holds every byte that it reads, except the file data that
// readData and discard pass through.
type stream struct {
	r    io.Reader
	pos  int64
	held []extent // sorted by off, with a gap between two extents
	size int64    // total bytes in held
	max  int64

	// seeker is set by Streamable, to skip the file data and not read it.
	// A Reader must read it, because a seek past the end of a file doesn't fail.
	seeker io.Seeker
}

// hold reads the stream up to the offset end and holds the bytes.
func (s *stream) hold(end int64) error {
	n := end - s.pos
	if n <= 0 {
		return nil
	}
	if n > s.max-s.size {
		return fmt.Errorf("%w: needs more than %d bytes of buffer", ErrNotStreamable, s.max)
	}
	if l := len(s.held); l == 0 || s.held[l-1].off+int64(len(s.held[l-1].data)) != s.pos {
		s.held = append(s.held, extent{off: s.pos})
	}
	last := &s.held[len(s.held)-1]
	buf := bytes.NewBuffer(last.data)
	m, err := io.CopyN(buf, s.r, n)
	last.data = buf.Bytes()
	s.pos += m
	s.size += m
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return err
}

// ReadAt implements io.ReaderAt. It reads the stream forward when the range
// is ahead of it.
func (s *stream) ReadAt(p []byte, off int64) (int, error) {
	end := off + int64(len(p))
	if off < 0 || end < off {
		return 0, fs.ErrInvalid
	}
	if err := s.hold(end); err != nil {
		return 0, err
	}
	data, err := s.find(off, end)
	return copy(p, data), err
}

// find returns the held bytes from off to end, which are behind the stream.
func (s *stream) find(off, end int64) ([]byte, error) {
	i, _ := slices.BinarySearchFunc(s.held, off, func(e extent, off int64) int {
		if e.off+int64(len(e.data)) <= off {
			return -1
		}
		return 1
	})
	if i == len(s.held) || s.held[i].off > off || s.held[i].off+int64(len(s.held[i].data)) < end {
		return nil, fmt.Errorf("%w: bytes %d to %d are not in the buffer", ErrNotStreamable, off, end)
	}
	return s.held[i].data[off-s.held[i].off : end-s.held[i].off], nil
}

// readData reads file data at off into p. It doesn't hold the bytes that it
// takes from the stream.
func (s *stream) readData(p []byte, off int64) (int, error) {
	if off < s.pos {
		return s.ReadAt(p[:min(int64(len(p)), s.pos-off)], off)
	}
	if err := s.hold(off); err != nil {
		return 0, err
	}
	n, err := s.r.Read(p)
	s.pos += int64(n)
	if err == io.EOF {
		// A source can give its last bytes with io.EOF. That must not end the file early.
		err = nil
		if n == 0 {
			err = io.ErrUnexpectedEOF
		}
	}
	return n, err
}

// discard skips the n bytes of file data at off. Like readData, it fails if
// the stream passed a part of them that it doesn't hold.
func (s *stream) discard(off, n int64) error {
	end := off + n
	if behind := min(end, s.pos); off < behind {
		if _, err := s.find(off, behind); err != nil {
			return err
		}
	}
	if end <= s.pos {
		return nil
	}
	if err := s.hold(off); err != nil {
		return err
	}
	n = end - s.pos
	if s.seeker != nil {
		if _, err := s.seeker.Seek(n, io.SeekCurrent); err != nil {
			return err
		}
	} else if m, err := io.CopyN(io.Discard, s.r, n); err != nil {
		s.pos += m
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return err
	}
	s.pos += n
	return nil
}

// streamEntry is a name in a directory. The entries don't hold their full
// paths, so that their memory doesn't grow with the depth of the tree.
type streamEntry struct {
	parent *streamEntry // nil for the root
	name   string
	nid    uint64
}

func (e *streamEntry) path() string {
	if e.parent == nil {
		return "."
	}
	var names []string
	for ; e.parent != nil; e = e.parent {
		names = append(names, e.name)
	}
	slices.Reverse(names)
	return strings.Join(names, "/")
}

// Reader provides sequential access to the contents of an EROFS image.
// Reader.Next advances to the next entry in the image (including the first),
// and then Reader can be treated as an io.Reader to access the file's data.
//
// Reader gives the entries in the order of fs.WalkDir. It holds the metadata
// of the image in memory and passes the file data through. This needs an
// image with the metadata before the data, and the data in the order of the
// entries, like the images from Create. For other images Reader holds the
// bytes that it must skip, up to its buffer limit, and then returns
// ErrNotStreamable.
type Reader struct {
	s     stream
	image *Image
	stack []*streamEntry
	seen  map[uint64]*streamEntry // first entry of each inode

	// The data of the current file: size bytes, of which the first direct
	// bytes are in data blocks and the rest is inline. off bytes are read.
	ino               Inode
	off, direct, size int64
}

// ReaderOption is an option of NewReader.
type ReaderOption func(*Reader)

// WithMaxBuffer sets the limit of the bytes of the image that a Reader holds
// in memory. The default is DefaultMaxBuffer. A Reader also keeps the names
// in the directories that it read, which takes a few times their size in
// the image.
func WithMaxBuffer(n int64) ReaderOption {
	return func(r *Reader) {
		r.s.max = n
	}
}

// NewReader creates a new Reader reading from r.
func NewReader(r io.Reader, opts ...ReaderOption) *Reader {
	sr := &Reader{s: stream{r: r, max: DefaultMaxBuffer}}
	for _, opt := range opts {
		opt(sr)
	}
	return sr
}

// Read reads from the current file in the image. It returns (0, io.EOF) when
// it reaches the end of that file, until Next is called to advance to the
// next file.
//
// Only a regular file without Header.HardLink has data. Read returns
// (0, io.EOF) for all other entries.
func (r *Reader) Read(p []byte) (int, error) {
	if r.off >= r.size {
		return 0, io.EOF
	}
	var (
		n   int
		err error
	)
	if r.off < r.direct {
		p = p[:min(int64(len(p)), r.direct-r.off)]
		n, err = r.s.readData(p, r.ino.dataOff+r.off)
	} else {
		p = p[:min(int64(len(p)), r.size-r.off)]
		n, err = r.s.ReadAt(p, r.ino.idataOff+r.off-r.direct)
	}
	r.off += int64(n)
	return n, err
}

// Next advances to the next entry in the image. Any remaining data in the
// current file is automatically discarded.
//
// io.EOF is returned at the end of the input.
func (r *Reader) Next() (*Header, error) {
	if r.image == nil {
		image, err := OpenImage(&r.s)
		if err != nil {
			return nil, err
		}
		r.image = image
		r.stack = []*streamEntry{{name: ".", nid: image.RootNid()}}
		r.seen = map[uint64]*streamEntry{}
	} else if r.direct > 0 {
		// Also skip the padding of the last data block, so that it isn't held.
		blockSize := int64(r.image.BlockSize())
		end := (r.direct + blockSize - 1) &^ (blockSize - 1)
		if err := r.s.discard(r.ino.dataOff+r.off, end-r.off); err != nil {
			return nil, err
		}
	}
	r.off, r.direct, r.size = 0, 0, 0

	if len(r.stack) == 0 {
		return nil, io.EOF
	}
	e := r.stack[len(r.stack)-1]
	r.stack = r.stack[:len(r.stack)-1]

	ino, err := r.image.Inode(e.nid)
	if err != nil {
		return nil, err
	}
	hdr := &Header{Name: e.path(), Inode: ino}

	first, linked := r.seen[e.nid]
	if linked {
		hdr.HardLink = first.path()
	} else {
		r.seen[e.nid] = e
	}
	switch {
	case ino.IsDir():
		if linked {
			return nil, fmt.Errorf("erofs: directory %s is also %s: %w", hdr.Name, hdr.HardLink, fs.ErrInvalid)
		}
		n := len(r.stack)
		if err := ino.IterDirents(func(name string, _ uint8, nid uint64) error {
			if name == "." || name == ".." {
				return nil
			}
			if !archivefs.ValidName(name) {
				return fmt.Errorf("erofs: name %q in %s: %w", name, hdr.Name, fs.ErrInvalid)
			}
			r.stack = append(r.stack, &streamEntry{e, name, nid})
			return nil
		}); err != nil {
			return nil, err
		}
		slices.Reverse(r.stack[n:])

	case ino.IsSymlink():
		if hdr.Linkname, err = ino.Readlink(); err != nil {
			return nil, err
		}

	case ino.IsRegular() && !linked:
		if ino.size > math.MaxInt64 {
			return nil, fmt.Errorf("erofs: size of %s: %w", hdr.Name, fs.ErrInvalid)
		}
		r.ino, r.size, r.direct = ino, int64(ino.size), int64(ino.size)
		if ino.DataLayout() == InodeDataLayoutFlatInline {
			r.direct &^= int64(r.image.BlockSize()) - 1
			// Read the inline data now, so that Next fails like Read if it isn't streamable.
			if _, err := r.s.ReadAt(make([]byte, r.size-r.direct), ino.idataOff); err != nil {
				return nil, err
			}
		}
	}

	return hdr, nil
}

// Streamable reports whether a Reader with the options opts can read the
// image src. It returns nil if it can, and the error of the Reader if not,
// which is ErrNotStreamable for a valid image. It reads only the metadata.
func Streamable(src io.ReaderAt, opts ...ReaderOption) error {
	sr := io.NewSectionReader(src, 0, math.MaxInt64)
	r := NewReader(sr, opts...)
	r.s.seeker = sr
	for {
		if _, err := r.Next(); err == io.EOF {
			return nil
		} else if err != nil {
			return err
		}
	}
}
