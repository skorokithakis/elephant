# Elephant

Elephant splits operator collections into immutable datasets and publishes public BitTorrent v1 torrents for providers to store.

## Build and install

Go 1.26.0 or newer is needed. Build the single binary from the repository root:

```sh
go build -o elephant ./cmd/elephant
```

Copy `elephant` to a directory on your PATH. There's no installer or package yet.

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

A background refresh runs once per second. It reloads the active dataset list from the catalogue, revalidates changed torrent metadata, builds a new immutable index snapshot, and adds newly ingested datasets to the seeder. The HTTP handlers read that shared snapshot, so polls, index downloads, metadata budgeting, assignment, and seeding use the same active set without reloading the catalogue or scanning torrent files on every request. Poll snapshot selection and assignment run under a shared lock that the refresh also takes, so a refresh can't swap the snapshot in the middle of a poll.

Active datasets are catalogue rows with a non-null `info_hash`, ordered by info hash. There is no retired state yet.

### Seeding

The server embeds an anacrolix/torrent client. It listens on `-bittorrent-listen`, uses the tracker URLs in each torrent, and enables DHT. There is no embedded tracker and no UPnP port forwarding.

Seed storage is read-only. The client hashes pieces through that storage when it adds a torrent, so same-size corruption leaves a piece incomplete and it isn't served. The server never writes, repairs, or creates files in the seed directory. Torrent files are checked against the dataset name and info hash before they are added.

A torrent add failure doesn't stop healthy torrents from starting. Torrent paths are opened non-blocking and must be regular files, so FIFOs and symlinks are rejected by the HTTP handler and seeder. The server applies the same 4 MiB bound and layout, tracker, and top-level metadata checks as provider clients: oversized files are rejected before reading, reads are capped during the read, and web seeds, DHT nodes, tracker lists, and piece layers are rejected. Missing, malformed, or non-regular torrent paths are skipped during startup and refresh, so the failed dataset stays in the index and is retried without blocking healthy datasets. The background refresh revalidates changed torrent files before publishing its next immutable snapshot, including files for datasets that were already seeded, and caches only successful validations so transient failures retry on later refreshes. Unchanged successfully validated files are not reread. Polls and assignment use that snapshot's torrent availability and sizes without rescanning the torrent directory. Invalid datasets are excluded from new assignments until they validate again, including a new provider's reported wanted list, and existing assignments to them stay sticky.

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

Poll requests require `Content-Type: application/json`. The body is limited to 4 MiB. Unknown fields, trailing JSON, null fields, and omitted required fields are rejected. Send `"datasets": []` when the provider has no datasets on disk.

Request body:

```json
{
  "token": "provider secret token",
  "allocated_bytes": 1000000000,
  "metadata_bytes": 100000000,
  "index_hash": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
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
- `metadata_bytes` is optional and is the space the provider gives to metadata and staging. It can't be negative. Older clients omit it and keep the data-only assignment rules.
- `index_hash` is optional and is the lowercase hexadecimal SHA-256 of the index the provider currently has stored, or an empty string when it has none. When `metadata_bytes` is present, the server counts one index copy only when this matches the current published index, and counts the index plus its staging copy when the field is omitted or different.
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

When `metadata_bytes` is present, assignment fits the same sticky choices and new picks to that budget as well as the data budget. The metadata cost covers the index (once when the provider already has the current index, twice for staging when it doesn't), state entries with their staging copy, a fixed reserve for the storage marker and operator key, and the actual `.torrent` sizes of wanted datasets and datasets the provider already reported on disk. A reported dataset still uses its metadata even when it is unwanted. On repeat polls, a provider that already holds the current index no longer pays for a second staging copy, leaving room for a small dataset under a tight allowance. Requests without `metadata_bytes` skip these checks and keep the legacy data-only behavior.

Update servers before clients. An updated client always sends `metadata_bytes` and `index_hash`, and an older server rejects the unknown fields. Requests without `metadata_bytes` keep the legacy data-only rules. A request that sends `metadata_bytes` without `index_hash` counts the staged index copy conservatively.

Error responses: `400` for invalid JSON or fields, `413` for oversized bodies, `415` for a wrong content type, and `500` when the published state or poll transaction fails. `GET /poll` returns `405`.

## Reverse proxy and peer addresses

The server speaks plain HTTP and doesn't terminate TLS or redirect. Bind it to loopback (the default) and put an HTTPS reverse proxy in front of it. Forward the original `Host` if the proxy needs it; the server doesn't build absolute URLs.

Polls record the provider's address from the TCP connection's remote address. The server ignores `X-Forwarded-For` and `Forwarded` headers because a provider could forge them, and future copy tests must connect to the provider at the address the poll came from.

A normal HTTP reverse proxy changes the connection's source address. Every provider behind it then appears to come from the proxy's address, so future copy tests and per-address limits can't tell providers apart. If you use a proxy, preserve the provider's source address at the TCP layer with a source-preserving proxy, or accept that this part of the design stays limited. The server doesn't implement PROXY protocol.

## Provider client

Create a JSON configuration file with one entry per HTTPS server:

```json
{
  "servers": [
    {
      "url": "https://archive.example",
      "public_key": "optional operator Ed25519 public key in hexadecimal",
      "storage_dir": "/var/lib/elephant/archive",
      "allocated_bytes": 1000000000,
      "upload_bytes_per_second": 1000000,
      "download_bytes_per_second": 1000000,
      "listen_address": "0.0.0.0:6881"
    }
  ]
}
```

Run the client with `elephant client -config /path/to/client.json`. It polls in the background until interrupted by SIGINT or SIGTERM.

Fields:

- `url` is the operator server URL and must use HTTPS. URLs that differ only by case, default port `443`, or a trailing slash are treated as the same server and rejected as duplicates.
- `public_key` is optional. When present, it pins the operator Ed25519 public key instead of trusting the first response.
- `storage_dir` is the server's storage root. A relative path is resolved from the configuration file directory.
- `allocated_bytes` is the total space allocated to that server and must be positive. The client reserves a metadata and staging allowance (10% of the allocation, clamped between 4 KiB and 64 MiB), declares only the remainder to the server for dataset data, and sends the allowance as `metadata_bytes` and its stored index hash as `index_hash` on every poll.
- `upload_bytes_per_second` and `download_bytes_per_second` are per-server bandwidth limits in bytes per second and must be positive.
- `listen_address` is the server's BitTorrent peer listener address.

Storage roots must be distinct and must not contain one another, including through symlinks. The client creates each root when missing and puts an `.elephant` marker in it. The marker binds the directory to the canonical server URL and stores a random 64-character hexadecimal provider token in a file readable only by its owner. Reopening the root must find the same marker and token, and refuses an unmarked directory that has any content. Only one client process can hold a storage root open at a time.

The client polls each configured server over HTTPS with its full state and validates responses strictly. It disables redirects, verifies the index hash, and verifies each wanted `.torrent` file's info hash, BitTorrent v1 layout, file paths, size bounds, and tracker URL metadata before accepting it. Torrents may only contain `manifest` and `<hash[0:2]>/<hash>` files; embedded DHT nodes, web seeds, and extra tracker lists are rejected. The client persists the index atomically as `index`, validated torrents under `torrents/`, and the pinned operator key as `operator-key`. On first valid contact it pins the server's operator key unless `public_key` is configured; a configured key replaces the stored key, and the client never replaces a stored key from a server response. Failed polls or outages leave existing storage untouched, and the client retries with jitter.

For each server, the client runs a BitTorrent v1 engine on that server's `listen_address` with the configured upload and download limits in bytes per second, tracker and DHT enabled, and automatic router port forwarding (UPnP) enabled. Wanted datasets download into `<storage_dir>/<info hash>/` with `manifest` and `<hash[0:2]>/<hash>` files. Downloads write private `.part` files inside the dataset directory and promote completed files, so completed data is never written through. Wanted downloads reuse verified content already present in another complete local dataset, and completed content files are verified against their SHA-256 names before hard linking to an existing copy in the same store. Completed files are read-only. Each poll reports every local dataset's downloaded bytes and whether the latest response wanted it. Unwanted datasets stay on disk and keep seeding. On restart the client reloads local dataset directories and seeds completed data offline, resuming incomplete downloads.

The client enforces the server's total allocation before accepting metadata or wanted changes. Metadata additions, including index, torrents, state, atomic-write staging and stale-cache cleanup, must fit within the metadata allowance before persistence. Dataset logical sizes, including unwanted marked copies, must fit within the declared dataset budget; when a new wanted dataset needs room, the client evicts only the oldest persistently marked unwanted dataset directories until it fits. An empty wanted list marks datasets unwanted but never evicts or wipes them. Persistent marks and sizes live in `state.json`. Deletion only touches valid dataset directories inside the marked storage root, never unrelated files or symlinks.

In the background the client re-verifies every piece of complete local datasets every 30 days by default. A failed piece marks the dataset incomplete in the next poll and schedules another repair download. Repairs always write private `.part` files. A shared hard-linked file is given a complete private copy through an atomic rename before any piece writes; an unshared file is moved to private staging without duplicating its bytes. After all pieces and content hashes verify, files are relinked to verified local copies and promoted read-only. On restart, leftover temporary link or copy files are removed, incomplete private copies that would shadow full final files are discarded, and complete pieces already present in interrupted `.part` files are checked and kept before any missing pieces are requested.

The client does not act on signed deletion orders yet.

## Provider workflow

A full run has 4 parts: create the operator key, ingest a collection, run the server behind an HTTPS reverse proxy, and start one client per provider.

```sh
./elephant keygen -private /secure/operator.key
./elephant ingest -collection gutenberg \
  -catalogue /var/lib/elephant/catalogue.db \
  -seed /srv/elephant/seed \
  -torrents /srv/elephant/torrents \
  -tracker udp://tracker.example:6969/announce \
  /srv/collections/gutenberg
./elephant server \
  -catalogue /var/lib/elephant/catalogue.db \
  -seed /srv/elephant/seed \
  -torrents /srv/elephant/torrents \
  -public-key <public key from keygen> \
  -http-listen 127.0.0.1:8080
```

Put an HTTPS reverse proxy in front of the server listener. Provider configs use the proxy's `https://` URL. Set `public_key` in each config to the operator public key so the first poll can't choose the key.

Run `./elephant client -config /etc/elephant/client.json` on each provider. The client polls the server, checks its quota, downloads wanted datasets, verifies every piece and content hash, and seeds completed data. Providers share data over BitTorrent through the configured tracker and DHT. Once one provider holds a full copy, another provider can fetch from it without the operator seed.

## Guarantees

- Dataset inputs stay immutable. Ingest hard-links originals and never edits them in place. Every torrent has 4 MiB pieces, a manifest, and paths limited to `manifest` and `<hash[0:2]>/<hash>`.
- The client checks the index SHA-256, each torrent info hash, BitTorrent v1 layout, file paths, size bounds, and tracker URL before writing metadata. It rejects embedded DHT nodes, web seeds, and tracker lists.
- Downloads write to private `.part` files. Final files are installed or hard-linked only after all piece hashes and content SHA-256 names verify. Completed files are read-only. Shared links are never written through.
- Metadata writes are atomic: index, torrents, state, and operator key files are replaced by rename. A bad response or network outage leaves existing data and seeding untouched.
- Quota checks cover the full server allocation: dataset logical sizes plus a metadata and staging allowance. Metadata is budgeted before persistence, stale torrent-only cache files are pruned, and the server fits assignments inside a reported `metadata_bytes` budget.
- Unwanted datasets are marked in `state.json` and stay seeded. The client evicts only the oldest marked owned dataset directories when a wanted dataset needs their room. An empty wanted list marks data but deletes nothing.
- Dataset cleanup and eviction only touch valid dataset directories inside the marked storage root. Unrelated files and symlinks are left alone.
- Each server has its own storage root, token, metadata, torrent engine, and bandwidth limits. The token lives in an owner-only `.elephant` marker bound to the server URL, and a storage root can only be held by one client process.
- Repairs and background checks follow the hard-link rules: private copies are staged before writes, files spanning piece boundaries are handled file by file, and links are recreated only after verification. Restart recovery removes interrupted temporaries, discards incomplete copies that would shadow good final files, and keeps complete pieces from interrupted `.part` files.
- The operator public key is pinned from configuration or on first valid contact. A configured key replaces the stored one, and server responses never replace it.

## Practical constraints and limits

- The server speaks plain HTTP. Use an HTTPS reverse proxy for provider traffic; it doesn't terminate TLS or redirect. A normal proxy rewrites peer source addresses, which limits future copy tests and per-address accounting. Use a source-preserving TCP proxy if that matters.
- Trackers and DHT are external. The server has no embedded tracker, web seed support, or UPnP forwarding. Provider clients enable UPnP by default, and the server seeder doesn't. Torrents need one `http`, `https`, or `udp` tracker URL.
- Provider-to-provider transfer needs a path between provider peers, either through the tracker and DHT or direct loopback in tests. Providers behind NAT without working port forwarding may not reach each other.
- Each server entry needs a dedicated, non-overlapping storage root. The marker binds it to that server URL. An unmarked nonempty directory is refused.
- `allocated_bytes` covers everything the client stores for that server. The metadata and staging allowance is 10% of the allocation, clamped between 4 KiB and 64 MiB, and the rest is the dataset budget declared to the server. Hard links reduce disk use, but logical quota still counts every dataset copy.
- Background piece checks run every 30 days by default and reset when the process restarts. Startup hashes all local pieces, which costs time on large libraries. Repairing a shared file can briefly copy the full file to private staging.
- Provider reports are unverified. Copy tests, swaps, retirement commands, deletion orders, replication, a rebuild command, GUI, and packaging aren't implemented. Deletion orders are ignored.
- The server trusts seed files after piece verification and won't repair corrupt or missing seed files. Seed data stays on the same filesystem as the originals because ingest hard-links it.
- There is no replication or passive replacement server. One server owns the SQLite catalogue and seeding.
