# Elephant

Elephant splits operator collections into immutable datasets and publishes public BitTorrent v1 torrents for providers to store.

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

- `-collection` is the collection name. It starts with a letter or digit and may contain letters, digits, `-`, `_`, and `.`.
- `-catalogue` is the SQLite catalogue path.
- `-seed` is the seed directory. Each dataset gets its own directory there.
- `-torrents` is the directory for generated `.torrent` files.
- `-tracker` is the operator tracker announce URL.
- `-size-cap` is the maximum dataset size in bytes, including escaped manifest bytes. A single file whose content and manifest line exceed the cap becomes a dataset of its own. The default is 10,000,000,000.
- `-file-cap` is the maximum number of files in a dataset. The default is 10,000.

Ingest writes one dataset directory at `<seed>/<collection>-<sequence>` and one torrent file at `<torrents>/<collection>-<sequence>.torrent`. Sequence numbers are 6 digits and start at `000001`. The dataset directory holds `manifest` and `<hash[0:2]>/<hash>` files.

Every torrent is public BitTorrent v1 with 4 MiB pieces. It announces to the operator tracker and leaves the private flag off, so DHT works. The info hash in the catalogue comes from the generated torrent.

### Ingest constraints

Source files are immutable inputs. Ingest hard-links originals into the seed directory, so editing an original in place changes the seed data too. The seed directory must be on the same filesystem as the source files. Symlinks and files that aren't regular files are rejected.

The source directory must not overlap the seed directory, the torrent directory, or the catalogue path. Ingest checks this before opening the catalogue or creating output directories. It resolves symlinks along existing paths and the nonexistent output suffix, so a symlinked parent or dangling symlink can't alias the database or another output into the collection source.

Repeating ingest skips paths already recorded with the same hash. A changed file at an existing path is an error. A new path gets a new dataset with its bytes, even when an older dataset holds identical content. Identical seed files are shared by hard links.

### Crash orphan handling

Errors clean up staged files and any published dataset whose catalogue row wasn't committed. A crash can still leave these behind:

- `.ingest-*` directories in the seed directory and `.torrent-*` files in the torrent directory are staging leftovers. Delete them.
- A crash after renaming the seed directory or torrent file but before committing the catalogue row can leave a final `<collection>-<sequence>` directory, torrent file, or both with no catalogue entry. The next ingest refuses to overwrite an existing dataset name. Remove the orphaned seed directory and torrent file, then run ingest again.

The catalogue row is committed last. If the row exists, the seed directory and torrent file were already published.

## Operator key

Create the operator Ed25519 key pair once, offline:

```sh
go run ./cmd/elephant keygen -private /secure/path/operator.key
```

Keygen writes the private key to a new file with mode `0600` and refuses to overwrite an existing file. The file holds the 64-byte private key as lowercase hexadecimal plus a newline. Keygen prints the 32-byte hexadecimal public key to standard output. Keep the private key off the server.

## Server

```sh
go run ./cmd/elephant server \
  -catalogue /var/lib/elephant/catalogue.db \
  -seed /srv/elephant/seed \
  -torrents /srv/elephant/torrents \
  -public-key <operator public key> \
  -http-listen 127.0.0.1:8080 \
  -bittorrent-listen :6881 \
  -poll-interval 5m
```

Flags:

- `-catalogue` is the existing SQLite catalogue.
- `-seed` is the existing seed directory.
- `-torrents` is the existing directory of `.torrent` files.
- `-public-key` is the operator Ed25519 public key in hexadecimal. The server has no private key flag and never reads the private key.
- `-http-listen` is the plain HTTP listen address. The default is `127.0.0.1:8080`.
- `-bittorrent-listen` is the BitTorrent listen address. The default is `:6881`.
- `-poll-interval` is the interval returned to clients. The default is `5m`.

The server requires an existing catalogue, seed directory, and torrent directory. It creates missing catalogue tables but doesn't create those paths.

### Discovered datasets

A background refresh runs once per second. It reloads the active dataset list from the catalogue, builds a new immutable index snapshot, and adds newly ingested datasets to the seeder. The HTTP handlers read that shared snapshot, so polls, index downloads, and seeding use the same active set without reloading the catalogue on every request. Poll snapshot selection and assignment run under a shared lock that the refresh also takes, so a refresh can't swap the snapshot in the middle of a poll.

Active datasets are catalogue rows with a non-null `info_hash`, ordered by info hash. There is no retired state yet.

### Seeding

The server embeds an anacrolix/torrent client. It listens on `-bittorrent-listen`, uses the tracker URLs in each torrent, and enables DHT. There is no embedded tracker and no UPnP port forwarding.

Seed storage is read-only. The client hashes pieces through that storage when it adds a torrent, so same-size corruption leaves a piece incomplete and it isn't served. The server never writes, repairs, or creates files in the seed directory. Torrent files are checked against the dataset name and info hash before they are added.

A torrent add failure doesn't stop healthy torrents from starting. The failed dataset stays in the index and is retried on every refresh. It's excluded from new assignments until it starts, including a new provider's reported wanted list, and existing assignments to it stay sticky.

## HTTP protocol

All endpoints use the plain HTTP listener. Send clients through the HTTPS reverse proxy described below.

### `GET /index`

Returns `text/plain; charset=utf-8` with one line per active dataset:

```
<info hash> <torrent name>
```

Lines are sorted by info hash. The `X-Elephant-Index-Hash` response header carries the lowercase hexadecimal SHA-256 of the response body. Responses include `Cache-Control: no-store`.

### `GET /torrents/<info hash>`

Returns `application/x-bittorrent` for an active dataset. The server parses the stored `.torrent` file and checks that its info hash matches the requested dataset. Unknown hashes return `404`; a missing or invalid stored torrent returns `500`.

### `POST /poll`

Poll requests require `Content-Type: application/json`. The body is limited to 4 MiB. Unknown fields, trailing JSON, omitted fields, and null fields are rejected. Send `"datasets": []` when the provider has no datasets on disk.

Request body:

```json
{
  "token": "provider secret token",
  "allocated_bytes": 1000000000,
  "port": 6881,
  "datasets": [
    {
      "info_hash": "0123456789abcdef0123456789abcdef01234567",
      "downloaded_bytes": 123456,
      "wanted": true
    }
  ]
}
```

Fields:

- `token` identifies the provider. A provider is registered on its first poll. The server stores the SHA-256 hash of the token in the catalogue and doesn't store the token itself.
- `allocated_bytes` is the space the provider gives to dataset data. It can't be negative.
- `port` is the provider's BitTorrent listen port, from 1 to 65535.
- `datasets` lists every dataset the provider has on disk. Each entry has the active dataset's `info_hash`, `downloaded_bytes` from 0 up to the dataset size, and `wanted` from the last poll. Duplicate, unknown, or out-of-range entries are rejected with `400`.

Response body:

```json
{
  "wanted": [
    "0123456789abcdef0123456789abcdef01234567"
  ],
  "poll_interval_seconds": 300,
  "public_key": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
  "index_hash": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
  "deletion_orders": []
}
```

Fields:

- `wanted` is the complete sorted list of active dataset info hashes the server wants this provider to hold.
- `poll_interval_seconds` is the configured poll interval rounded up to whole seconds, with a minimum of 1.
- `public_key` is the operator Ed25519 public key in lowercase hexadecimal.
- `index_hash` matches `X-Elephant-Index-Hash` for the same published snapshot.
- `deletion_orders` is always `[]` in this milestone. Deletion orders aren't implemented.

Assignment keeps existing assignments sticky. It walks them oldest first and keeps each one that still fits the remaining allocation, skipping a dataset that doesn't fit so later smaller ones can stay. For example, assignments of 60, 70, and 20 bytes under a 90-byte quota keep the 60 and 20 byte datasets. Filling free space then picks fitting datasets with the fewest live assignments. The count cap is 20, and 1 pick in 10 ignores counts and picks a random fitting dataset. A provider counts as live for 24 hours after its last poll.

Error responses: `400` for invalid JSON or fields, `413` for oversized bodies, `415` for a wrong content type, and `500` when the published state or poll transaction fails. `GET /poll` returns `405`.

## Reverse proxy and peer addresses

The server speaks plain HTTP and doesn't terminate TLS or redirect. Bind it to loopback (the default) and put an HTTPS reverse proxy in front of it. Forward the original `Host` if the proxy needs it; the server doesn't build absolute URLs.

Polls record the provider's address from the TCP connection's remote address. The server ignores `X-Forwarded-For` and `Forwarded` headers because a provider could forge them, and future copy tests must connect to the provider at the address the poll came from.

A normal HTTP reverse proxy changes the connection's source address. Every provider behind it then appears to come from the proxy's address, so future copy tests and per-address limits can't tell providers apart. If you use a proxy, preserve the provider's source address at the TCP layer with a source-preserving proxy, or accept that this part of the design stays limited. The server doesn't implement PROXY protocol.

## Limitations in this milestone

- There is no provider client product. The poll protocol and torrent publishing are for future clients.
- Provider reports are unverified. There are no copy tests, and swaps are not implemented.
- There are no retirement commands and no deletion orders. Every catalogue row with an info hash is active, and every poll returns an empty `deletion_orders` array.
- There is no replication or passive replacement server. One server owns the SQLite catalogue and seeding.
- The server trusts seed files after read-only piece verification. It won't repair a corrupt or missing seed file.
- Seed data uses hard links, so the seed directory must stay on the same filesystem as the originals.
- The tracker and DHT are external. The server doesn't provide a tracker, and it doesn't ask a router to open the BitTorrent port.
