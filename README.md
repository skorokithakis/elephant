# Elephant

Elephant preserves operator collections by splitting them into immutable datasets and publishing public BitTorrent v1 torrents to providers.

## Ingest

Run ingest on a collection directory:

```sh
go run ./cmd/elephant ingest \
  -collection gutenberg \
  -catalogue /var/lib/elephant/catalogue.db \
  -seed /srv/elephant/seed \
  -torrents /srv/elephant/torrents \
  -tracker udp://tracker.example:6969/announce \
  /srv/collections/gutenberg
```

Flags:

- `-collection` is the collection name. It must start with a letter or digit and may contain letters, digits, `-`, `_`, and `.`.
- `-catalogue` is the SQLite catalogue path.
- `-seed` is the seed directory. Each dataset gets its own directory there.
- `-torrents` is the directory for generated `.torrent` files.
- `-tracker` is the operator tracker announce URL.
- `-size-cap` is the maximum dataset size in bytes, including escaped manifest bytes. A single file whose content and manifest line exceed the cap becomes a dataset of its own. The default is 10,000,000,000.
- `-file-cap` is the maximum number of files in a dataset. The default is 10,000.

The command writes one dataset directory at `<seed>/<collection>-<sequence>` and one torrent file at `<torrents>/<collection>-<sequence>.torrent`. Sequence numbers are 6 digits, starting at `000001`. The dataset directory contains `manifest` and `<hash[0:2]>/<hash>` files.

Each torrent is public BitTorrent v1 with 4 MiB pieces. It announces to the operator tracker and leaves the private flag off, so DHT works. The info hash stored in the catalogue is taken from the generated torrent.

## Constraints

Source files are immutable inputs. Ingest hard-links originals into the seed directory, so editing an original in place also changes the seed data. The seed directory must be on the same filesystem as the source files. Ingest rejects symlinks and files that are not regular files.

The source directory must not overlap the seed directory, the torrent directory, or the catalogue path. Ingest checks this before opening the catalogue or creating output directories, resolving symlinks along existing paths and the nonexistent output suffix. A symlinked parent or dangling symlink cannot alias the database or another output into the collection source.

Repeating ingest skips paths already recorded with the same hash. A changed file at an existing path is an error. A new path gets a new dataset that contains its bytes, even when an older dataset holds identical content. Identical seed files are shared by hard links.

## Crash orphan handling

Normal errors clean up staged files and any published dataset whose catalogue row was not committed. A crash can still leave these behind:

- `.ingest-*` directories in the seed directory and `.torrent-*` files in the torrent directory are staging leftovers. Delete them safely.
- A crash after renaming the seed directory or torrent file but before committing the catalogue row can leave a final `<collection>-<sequence>` directory, torrent file, or both with no catalogue entry. The next ingest refuses to overwrite an existing dataset name. Remove the orphaned seed directory and torrent file, then run ingest again.

The catalogue row is committed last. If it exists, the seed directory and torrent file were already published.
