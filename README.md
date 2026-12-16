# archivefs

Implementations of Go's [io/fs.FS](https://pkg.go.dev/io/fs#FS) interface for 
various archive types.

## Supported Archive Types

- [ar](https://en.wikipedia.org/wiki/Ar_(Unix))
- [cpio](https://en.wikipedia.org/wiki/Cpio)
- [erofs](https://en.wikipedia.org/wiki/EROFS)
- [tar](https://en.wikipedia.org/wiki/Tar_(computing))

## Usage

```go
package main

import (
  "log"
  "os"

  "github.com/unikraft/go-archivefs/tarfs"
)

func main() {
  f, err := os.Open("example.tar")
  if err != nil {
    log.Fatal(err)
  }
  defer f.Close()

  fsys, err := tarfs.Open(f)
  if err != nil {
    log.Fatal(err)
  }

  // Do something with the filesystem.
}
```

An erofs image can also be read from a stream, in one forward pass:

```go
r := erofs.NewReader(conn)
for {
  hdr, err := r.Next()
  if err == io.EOF {
    break
  }
  if err != nil {
    log.Fatal(err)
  }

  // Use hdr, and read the data of a regular file from r.
}
```

This needs an image with the metadata before the data, like the images
from `erofs.Create`. For other images `Next` and `Read` can return
`erofs.ErrNotStreamable`. `erofs.Streamable` checks an image that is
in a file.

## License

This project is licensed under the Mozilla Public License 2.0 - see the 
[LICENSE](LICENSE) file for details.
