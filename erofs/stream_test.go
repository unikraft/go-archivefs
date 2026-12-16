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
	"encoding/binary"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"testing"
	"testing/fstest"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/require"
)

// requireStream checks that r gives the entries of the image img like
// fs.WalkDir over Open does.
func requireStream(t *testing.T, img []byte, r *Reader) {
	t.Helper()
	fsys, err := Open(bytes.NewReader(img))
	require.NoError(t, err)

	seen := map[uint64]string{}
	require.NoError(t, fs.WalkDir(fsys, ".", func(name string, d fs.DirEntry, err error) error {
		require.NoError(t, err)
		hdr, err := r.Next()
		require.NoError(t, err, name)
		require.Equal(t, name, hdr.Name)

		fi, err := d.Info()
		require.NoError(t, err)
		ino := fi.Sys().(*Inode)
		require.Equal(t, ino.Nid(), hdr.Inode.Nid(), name)
		require.Equal(t, fi.Mode(), hdr.Inode.Mode(), name)
		wantXattrs, err := ino.GetXattrs()
		require.NoError(t, err)
		xattrs, err := hdr.Inode.GetXattrs()
		require.NoError(t, err)
		require.Equal(t, wantXattrs, xattrs, name)

		var (
			wantData []byte
			wantLink string
		)
		first, linked := seen[ino.Nid()]
		if !linked {
			seen[ino.Nid()] = name
		}
		switch {
		case fi.Mode().Type() == fs.ModeSymlink:
			wantLink, err = fsys.ReadLink(name)
			require.NoError(t, err)
		case fi.Mode().IsRegular() && !linked:
			wantData, err = fs.ReadFile(fsys, name)
			require.NoError(t, err)
		}
		require.Equal(t, wantLink, hdr.Linkname, name)
		require.Equal(t, first, hdr.HardLink, name)
		data, err := io.ReadAll(r)
		require.NoError(t, err, name)
		require.True(t, bytes.Equal(wantData, data), "data of %s", name)
		return nil
	}))

	_, err = r.Next()
	require.ErrorIs(t, err, io.EOF)
}

// readAll reads all the entries of r and their data.
func readAll(r *Reader) error {
	for {
		if _, err := r.Next(); err == io.EOF {
			return nil
		} else if err != nil {
			return err
		}
		if _, err := io.Copy(io.Discard, r); err != nil {
			return err
		}
	}
}

type xattrSys map[string]string

func (x xattrSys) GetXattrs() (map[string]string, error) { return x, nil }

func TestReaderRoundTrip(t *testing.T) {
	testFS := fstest.MapFS{
		"dir/data":  &fstest.MapFile{Data: bytes.Repeat([]byte("0123456789"), 100_000), Mode: 0o644},
		"dir/sub/x": &fstest.MapFile{Data: []byte("x"), Mode: 0o755, Sys: xattrSys{"user.k": "v"}},
		"fifo":      &fstest.MapFile{Mode: fs.ModeNamedPipe | 0o644},
		"hard1":     &fstest.MapFile{Data: []byte("hard"), Mode: 0o644, Sys: inodeSys{7, 2}},
		"hard2":     &fstest.MapFile{Data: []byte("hard"), Mode: 0o644, Sys: inodeSys{7, 2}},
		"link":      &fstest.MapFile{Data: []byte("dir/data"), Mode: fs.ModeSymlink | 0o777},
		"sym1":      &fstest.MapFile{Data: []byte("fifo"), Mode: fs.ModeSymlink | 0o777, Sys: inodeSys{8, 2}},
		"sym2":      &fstest.MapFile{Data: []byte("fifo"), Mode: fs.ModeSymlink | 0o777, Sys: inodeSys{8, 2}},
	}
	// The dirents of "big" need more than one block, so they are in the data area.
	for i := range 300 {
		testFS[fmt.Sprintf("big/%04d", i)] = &fstest.MapFile{Data: []byte("1"), Mode: 0o644}
	}
	img, _ := newImage(t, testFS)

	// The buffer limit is far below the size of the data and of the padding
	// of the data blocks, so this fails if Create stops writing the metadata
	// first and the data in walk order.
	r := NewReader(iotest.OneByteReader(bytes.NewReader(img)), WithMaxBuffer(64<<10))
	requireStream(t, img, r)
	require.NoError(t, Streamable(bytes.NewReader(img), WithMaxBuffer(64<<10)))
}

func TestReaderSkipsUnreadData(t *testing.T) {
	c := bytes.Repeat([]byte("c"), 5000)
	img, _ := newImage(t, fstest.MapFS{
		"a": &fstest.MapFile{Data: bytes.Repeat([]byte("a"), 5000), Mode: 0o644},
		"b": &fstest.MapFile{Data: bytes.Repeat([]byte("b"), 5000), Mode: 0o644},
		"c": &fstest.MapFile{Data: c, Mode: 0o644},
	})

	pr, pw, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() { pr.Close() })
	go func() {
		_, _ = pw.Write(img)
		pw.Close()
	}()

	// The limit has room for the metadata only, so Next can't hold the data that it skips.
	r := NewReader(pr, WithMaxBuffer(BlockSize))
	for _, want := range []string{".", "a"} {
		hdr, err := r.Next()
		require.NoError(t, err)
		require.Equal(t, want, hdr.Name)
	}
	_, err = io.ReadFull(r, make([]byte, 10))
	require.NoError(t, err)
	for _, want := range []string{"b", "c"} {
		hdr, err := r.Next()
		require.NoError(t, err)
		require.Equal(t, want, hdr.Name)
	}
	got, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, c, got)
}

func TestReaderTruncated(t *testing.T) {
	img, _ := newImage(t, fstest.MapFS{
		"a": &fstest.MapFile{Data: bytes.Repeat([]byte("a"), 3*BlockSize), Mode: 0o644},
	})
	// The image ends in the data of "a". The source gives the last bytes with io.EOF.
	cut := img[:len(img)-BlockSize-100]

	r := NewReader(iotest.DataErrReader(bytes.NewReader(cut)))
	for _, want := range []string{".", "a"} {
		hdr, err := r.Next()
		require.NoError(t, err)
		require.Equal(t, want, hdr.Name)
	}
	_, err := io.ReadAll(r)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)

	// Next also fails when it skips the data, from a source that can seek past its end.
	r = NewReader(bytes.NewReader(cut))
	for range 2 {
		_, err := r.Next()
		require.NoError(t, err)
	}
	_, err = r.Next()
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)

	require.ErrorIs(t, Streamable(bytes.NewReader(cut)), io.ErrUnexpectedEOF)
}

func TestReaderInvalidSize(t *testing.T) {
	// The modification time gives "a" an extended inode, which has a size of 64 bits.
	img, fsys := newImage(t, fstest.MapFS{
		"a": &fstest.MapFile{Data: []byte("a"), Mode: 0o644, ModTime: time.Unix(1, 0)},
	})
	fi, err := fsys.Stat("a")
	require.NoError(t, err)
	// The size is at byte 8 of an extended inode.
	size := img[fsys.image.sb.NidToOffset(fi.Sys().(*Inode).Nid())+8:]
	// The inode is in the block of the superblock, which its checksum covers.
	img[SuperBlockOffset+8] &^= EROFS_FEATURE_COMPAT_SB_CHKSUM

	// The data of these sizes, with the padding of its last block, ends after the last offset.
	for _, n := range []uint64{math.MaxUint64, math.MaxInt64 - BlockSize} {
		binary.LittleEndian.PutUint64(size, n)
		require.ErrorIs(t, readAll(NewReader(bytes.NewReader(img))), fs.ErrInvalid, n)
		require.ErrorIs(t, Streamable(bytes.NewReader(img)), fs.ErrInvalid, n)
	}
}

func TestReaderEmptyInlineFile(t *testing.T) {
	img, fsys := newImage(t, fstest.MapFS{"a": &fstest.MapFile{Mode: 0o644}})

	// Create gives an empty file the flat plain layout. Other writers can give it the inline one.
	fi, err := fsys.Stat("a")
	require.NoError(t, err)
	// The format is the first field of a compact and of an extended inode.
	format := img[fsys.image.sb.NidToOffset(fi.Sys().(*Inode).Nid()):]
	binary.LittleEndian.PutUint16(format, setBits(binary.LittleEndian.Uint16(format),
		InodeDataLayoutFlatInline, InodeDataLayoutBit, InodeDataLayoutBits))
	// The inode is in the block of the superblock, which its checksum covers.
	img[SuperBlockOffset+8] &^= EROFS_FEATURE_COMPAT_SB_CHKSUM

	requireStream(t, img, NewReader(bytes.NewReader(img)))
}

func TestReaderFromMkfs(t *testing.T) {
	img, err := os.ReadFile(filepath.Join("testdata", "toybox.img"))
	require.NoError(t, err)
	requireStream(t, img, NewReader(bytes.NewReader(img)))
}

func TestReaderNotStreamable(t *testing.T) {
	data := bytes.Repeat([]byte("d"), 2*BlockSize)
	testFS := fstest.MapFS{
		"a": &fstest.MapFile{Data: data, Mode: 0o644},
		"b": &fstest.MapFile{Data: data, Mode: 0o644},
	}

	// craft makes an image where the inodes of "a" and "b" have the data
	// block addresses that change gives them.
	craft := func(t *testing.T, change func(a, b uint32) (uint32, uint32)) []byte {
		img, fsys := newImage(t, testFS)
		var addrs [2][]byte
		for i, name := range []string{"a", "b"} {
			fi, err := fsys.Stat(name)
			require.NoError(t, err)
			// The block address is at byte 16 of a compact and of an extended inode.
			off := fsys.image.sb.NidToOffset(fi.Sys().(*Inode).Nid()) + 16
			addrs[i] = img[off : off+4]
		}
		a, b := change(binary.LittleEndian.Uint32(addrs[0]), binary.LittleEndian.Uint32(addrs[1]))
		binary.LittleEndian.PutUint32(addrs[0], a)
		binary.LittleEndian.PutUint32(addrs[1], b)
		// The inodes are in the block of the superblock, which its checksum covers.
		img[SuperBlockOffset+8] &^= EROFS_FEATURE_COMPAT_SB_CHKSUM
		return img
	}
	t.Run("DataBeforeEarlierData", func(t *testing.T) {
		img := craft(t, func(a, b uint32) (uint32, uint32) { return b, a })

		// The reader must hold the data of "b" to get to the data of "a".
		requireStream(t, img, NewReader(bytes.NewReader(img)))
		require.NoError(t, Streamable(bytes.NewReader(img)))

		limit := WithMaxBuffer(2 * BlockSize)
		require.ErrorIs(t, readAll(NewReader(bytes.NewReader(img), limit)), ErrNotStreamable)
		require.ErrorIs(t, Streamable(bytes.NewReader(img), limit), ErrNotStreamable)
	})

	t.Run("DataReadTwice", func(t *testing.T) {
		img := craft(t, func(a, _ uint32) (uint32, uint32) { return a, a })

		require.ErrorIs(t, readAll(NewReader(bytes.NewReader(img))), ErrNotStreamable)
		require.ErrorIs(t, Streamable(bytes.NewReader(img)), ErrNotStreamable)
	})
}

func FuzzReader(f *testing.F) {
	buf := newBytesWriterAt(0)
	require.NoError(f, Create(buf, fstest.MapFS{
		"dir/file": &fstest.MapFile{Data: bytes.Repeat([]byte("f"), 5000), Mode: 0o644},
		"link":     &fstest.MapFile{Data: []byte("dir/file"), Mode: fs.ModeSymlink | 0o777},
	}))
	seed := buf.Bytes()
	// The checksum covers the inodes, so a mutated image would fail before Next.
	seed[SuperBlockOffset+8] &^= EROFS_FEATURE_COMPAT_SB_CHKSUM
	f.Add(seed)

	f.Fuzz(func(t *testing.T, img []byte) {
		const limit = 1 << 20
		r := NewReader(bytes.NewReader(img), WithMaxBuffer(limit))
		_ = readAll(r)
		require.LessOrEqual(t, r.s.size, int64(limit))
	})
}
