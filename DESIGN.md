# Elephant system design

Elephant (name TBD) is a distributed storage system. Users donate disk space to server operators (archive.org, Library Genesis, Sci-Hub, etc.), and the data moves over BitTorrent.

## Problem and use case

Large digital archives pay a lot for storage and bandwidth. Many users would donate disk space to help preserve these collections, but today that means managing torrents by hand, and the tools don't serve the operator's needs: getting rare content copied first, adding new content, and making the most of limited volunteer storage.

Size is the main obstacle. Collections are often measured in terabytes, and a provider with 100 GB to spare can't help with a collection that ships as 500 GB torrents.

Elephant lets the operator decide centrally what is stored where, whilst volunteers only donate space. The operator's tool cuts each collection into datasets of a few gigabytes, so any provider can hold some of them. The server sends rare datasets out first, and the client runs unattended once it is configured.

The goal is distribution and preservation. Retrieval for end users is out of scope, but anyone can build it on top if the operator publishes the torrent files.

## Terminology

- **Operator**: The party that has files to preserve and runs the Elephant server (e.g. archive.org, Library Genesis).
- **Provider**: The party that runs the Elephant client and donates disk space.
- **Collection**: A named set of files the operator wants preserved (e.g. a library of books). A collection grows over time.
- **Dataset**: A fixed group of files from one collection, distributed as one torrent. It is the unit the server assigns to providers. A dataset never changes after it is published.
- **Size cap**: The largest total size a dataset can have. The operator sets it (starting value: 10 GB).
- **Manifest**: A text file inside each dataset that maps file hashes to original file names.
- **Index**: The list of every active dataset's ID and name. Every client keeps a copy.
- **Seed**: The operator's machine that holds every dataset and uploads it to the first providers.
- **Live client**: A client that has polled the server within the liveness window (starting value: 24 hours).
- **Copy**: A dataset that a live client holds in full. The seed does not count as a copy.
- **Tracker**: A standard BitTorrent service that tells peers about each other.
- **DHT**: BitTorrent's peer discovery method that needs no tracker.

## Architecture

Elephant is one Go program with three commands.

- `elephant ingest` runs on the operator's machine. It turns a directory of files into datasets and torrents.
- `elephant server` runs on the operator's machine. It answers client polls, decides which client stores which dataset, and seeds every dataset.
- `elephant client` runs on the provider's machine as a background daemon. It polls the server, then downloads and seeds what the server asks for.

The client and the server each embed a BitTorrent engine, the [anacrolix/torrent](https://github.com/anacrolix/torrent) library. The provider installs one program and nothing else.

```mermaid
flowchart LR
    subgraph Operator
        files[Collection files] --> ingest[elephant ingest]
        ingest --> database[(Database)]
        ingest --> seeddata[Seed data and .torrent files]
        database --> server[elephant server]
        seeddata --> server
        tracker[Stock tracker]
    end
    subgraph Providers
        clienta[elephant client A]
        clientb[elephant client B]
    end
    clienta -- "poll over HTTPS" --> server
    clientb -- "poll over HTTPS" --> server
    server <-- "BitTorrent" --> clienta
    server <-- "BitTorrent" --> clientb
    clienta <-- "BitTorrent" --> clientb
```

There are two kinds of traffic.

- **Elephant protocol.** A client talks only to its server, over HTTPS. Clients never ask each other for anything at this level. Only the operator decides what each client stores.
- **BitTorrent.** Providers and the seed exchange dataset data as ordinary torrent peers. Each dataset has its own swarm.

## Ingest

The operator runs `elephant ingest` with a directory and a collection name. The tool:

1. Computes the SHA-256 hash of every file.
2. Looks each hash up in the database. A file that an active dataset already holds is not packed again. Only its name is recorded.
3. Packs the remaining files into datasets, each at most one size cap in total. A single file larger than the cap becomes a dataset of its own.
4. Builds one torrent per dataset and records the dataset in the database.
5. Places each dataset's files in the seed directory as hard links to the originals, so the operator does not store the data twice. The originals must not be edited in place afterwards.

The operator runs the tool again whenever the collection has new files. Existing datasets stay as they are, and the new files go into new datasets.

Deduplication happens here, once, on the operator's side. No two active datasets contain the same file, so clients never have to share files between datasets.

### Dataset layout

Inside a torrent, files are named by their content hash:

```
<hash[0:2]>/<full hash>
manifest
```

For example, a file with hash `123456789abcdef…` is stored at `12/123456789abcdef…`. Original names with odd characters, long paths, or names that differ only by case never touch the provider's filesystem.

`manifest` is in the format of the `sha256sum` tool, one line per file, with paths relative to the collection root:

```
123456789abcdef…  Charles Dickens/Great Expectations.pdf
```

Two names with the same content are two lines with the same hash. A manifest can also name a file that an older dataset holds (step 2 above). Rebuilding that name then needs both torrents.

### Dataset identity

A dataset's ID is the info hash of its torrent (BitTorrent's own hash of the torrent's content description). The client can therefore check any .torrent file it receives against the ID it was given.

The torrent's name is the collection name and a sequence number, e.g. `gutenberg-000042`. A torrent therefore says which collection it belongs to.

Torrents are BitTorrent v1 and public. They list the operator's tracker and also allow DHT. The tracker gives fast peer discovery. DHT keeps the swarm findable if the operator disappears.

## Client and server protocol

The client polls the server every few minutes. The server sets the interval in each response, and the client adds a random delay so that clients do not all poll at once.

Each poll carries the client's full state:

- A secret token that identifies the client. The client generates it at random on first run. A client the server has not seen before is registered by its first poll.
- The space the provider has allocated.
- Every dataset the client has on disk: its ID, how much of it is downloaded, and whether the server wanted it at the last poll.

The response is the complete list of datasets the server wants this client to hold. The client compares it with what it has and works out what to do. Because both sides send full state, a lost or repeated message cannot cause a wrong action.

The client downloads the .torrent file for a new dataset from the server over HTTPS.

### The index

The index is a text file with one line per active dataset: the dataset ID and the torrent name. At about 50 bytes per line, 10,000 datasets come to roughly 500 KB.

Each response carries the hash of the current index. When that differs from the hash of the copy the client has, the client downloads the new index from the server and keeps it as `index` in its storage directory.

The index exists for the day the operator is gone. A dataset ID is enough for any BitTorrent client to find a dataset's swarm, so one provider's copy of the index leads to every dataset. See [Failure scenarios](#failure-scenarios).

## Assignment

The server keeps two counts per dataset:

- **assigned**: the number of live clients whose wanted list contains the dataset.
- **complete**: how many of those report it fully downloaded.

When a client polls, the server:

1. Takes the client's current wanted list. If the server has no record of this client, it uses the list the client reported.
2. Removes datasets the operator has retired.
3. Fills the free space. It picks datasets at random with weight `1 / (min(assigned, C) + 1)`, skips any that do not fit, and stops when nothing more fits.
4. If the client was already full, tries one swap (see below).
5. Stores the new wanted list and returns it.

The weight favours datasets with few assignments. It uses `assigned`, which changes the moment the server hands a dataset out, so clients that poll at the same time do not all receive the same rare dataset.

The cap `C` (starting value: 20) is the defence against false reports. Without it, an attacker who registers a thousand fake clients that all claim one dataset would push its weight to almost zero and stop its distribution. With it, every dataset above `C` assignments has the same weight, however many clients claim it.

Assignments are sticky. The server never moves a dataset off a client just to improve the picture, because every move costs a full download.

### Swaps

A full network could never take new content, so one exception exists. When a client is full, the server may replace one dataset X on it with a rarer dataset K, if X has at least `N` more complete copies than K has assignments (starting value of `N`: 3) and K fits in the space X frees.

The margin stops datasets from moving back and forth. The server makes at most one swap per poll.

After every start, the server makes no swaps for two poll intervals. A new replica has no client records, and a server that was down for long has stale ones. In both cases the counts are too low to trust until every live client has polled once.

### Capacity

The total size of a wanted list never exceeds the space the client declared. The client checks this itself and refuses a list that is too large: it keeps its current state and reports again at the next poll.

## Client operation

Configuration is a file with one entry per server: the server URL, the space allocated, the storage directory, and upload and download rate limits. After that the client needs no attention.

On each response, the client:

1. Refuses the list if it exceeds the allocated space.
2. For each wanted dataset it does not have: downloads the .torrent file, checks it against the dataset ID, and starts the download into `<storage directory>/<dataset ID>/`.
3. Marks every dataset it has that is no longer wanted. It keeps the data and keeps seeding it.
4. Deletes marked datasets only when it needs the space for wanted ones, starting with the one that has been marked longest.

A marked dataset that becomes wanted again is simply unmarked. Nothing is downloaded twice.

Step 4 is the answer to accidental deletion. A wrong response, even an empty one, destroys nothing by itself. Data only goes when new data needs the room.

Two more rules protect the provider's disk:

- The client creates its storage directory and puts a marker file in it. It refuses to use a directory that has content but no marker.
- The only things it ever deletes are dataset directories inside that marked directory.

The client asks the router to open a port automatically (UPnP), so that providers on home connections can accept incoming peers where the router allows it.

## Dataset management

The operator has two actions:

- **Ingest** new files, which creates new datasets.
- **Retire** a dataset. The server drops it from every wanted list. Clients keep it until they need the space.

To take one file out of a published dataset, the operator retires the dataset, removes the file from the collection directory, and runs ingest again. The remaining files are no longer in an active dataset, so ingest packs them into a new one. Providers download that new dataset in full.

## Server database

The server stores:

- Datasets: ID, collection, size, active or retired.
- Files: hash, size, and the dataset that holds each one.
- Names: the original names for each hash.
- Clients: token, allocated space, last poll time, wanted list, and reported progress.

The first version uses SQLite.

## Replication and resilience

A second server needs only the dataset records and the .torrent files. Clients that connect to it report what they hold, and it rebuilds the client records from those reports.

## Failure scenarios

### A provider leaves

The provider stops polling. Once the liveness window has passed, the server no longer counts its datasets. Those datasets now have fewer assignments, so their selection weight rises. Providers with free space receive them, and full providers can receive them through a swap. The data comes from the remaining copies or from the seed.

A provider that comes back reports what it still holds and is counted again.

A dataset is lost only when every copy and the seed are gone.

### The server is down for a while

Clients keep their data, keep seeding, and keep retrying the poll. Nothing is added or removed until the server answers again.

### The operator is gone for good

Everything needed to rebuild the collections is on the providers: the data, the manifests inside the datasets, and the index. Nothing has to be saved from the operator beforehand.

1. Get the `index` file from any provider. Elephant has no channel for this once the server is gone, so a provider has to publish it by other means.
2. Download each dataset in the index with any BitTorrent client, using the magnet link `magnet:?xt=urn:btih:<dataset ID>`. The client finds peers through DHT and gets the torrent's description from them.
3. Read each dataset's `manifest`. For every line, copy the file at `<hash[0:2]>/<hash>` to `<collection>/<path>`. The collection name comes from the torrent name. If the file is not in that dataset, it is at the same hash path in another one.
4. Check each file: its SHA-256 hash must equal its file name.

A planned command, `elephant rebuild`, does steps 3 and 4 over a directory of downloaded datasets. It is not part of the first version.

To fetch one file, download only the `manifest` of each dataset, find the line with the name, and download that one file from its swarm.

Two limits apply. Only datasets that still have a reachable copy can be recovered, and a provider's index is only as recent as its last poll.

## Security considerations

- **The provider trusts the operator completely.** The provider stores and uploads whatever the operator selects, from the provider's own IP address. Each server entry in the configuration is a separate decision to trust that operator.
- **The server URL is fixed.** The server cannot tell clients to move to another URL. The operator can move the server with DNS.
- **A compromised server can still evict data.** It cannot delete directly, but it can assign new datasets that fill the space. A defence would be an operator signing key that the client pins, with the dataset list signed offline. This is not built.
- **The client token is a secret.** Anyone who knows it can report as that client.
- **Client reports are not verified.** A client can claim datasets it does not hold. The cap `C` limits what such claims can do to distribution. It does not detect them.

## Known weaknesses

- **Nothing tests a copy.** Copy counts come from client reports. The real fix is for the server to request random pieces from a client over BitTorrent. This is not built.
- **Home routers.** Two providers behind NAT (the address translation in home routers) often cannot connect to each other. A dataset held only by such providers is less available than its copy count says.
- **Uptime.** A client that is online two hours a day counts the same as one that is always on.
- **Takedowns are slow on provider disks.** A retired dataset stays on a provider until that provider needs the space.
- **Small caps mean many torrents.** 100 TB at a 10 GB cap is 10,000 torrents for the seed to serve. How the BitTorrent engine behaves at that count is untested.
- **Small clients.** A provider with less space than the smallest dataset stores nothing.

## Decisions and rejected alternatives

- **Datasets under a size cap** instead of assigning parts of a large torrent. Assigning parts would make rarity, reports, and assignment all work per file.
- **Immutable datasets that never overlap** instead of datasets that share files and are replaced by successors. Sharing needs one common directory on the client, a scan of every manifest, and a "delete anything not listed" step, which is the most dangerous code a client could have. The cost of this choice: changing a published dataset means a full download of its replacement.
- **Weighted random selection** instead of an exact knapsack solution. A slightly imperfect fill costs little, and the random pick is needed anyway against false reports.
- **An embedded BitTorrent engine** instead of driving an external client such as Transmission. An external client is a second program the provider has to install and configure, and Elephant would have to coexist with torrents the provider manages by hand.
- **BitTorrent v1.** Every client speaks it. BitTorrent v2's advantage here was sharing files between torrents, which this design no longer needs.
- **A full wanted list in each response** instead of add and remove commands.
- **Deleting only when space is needed** instead of deleting on instruction.
- **No URL redirect.** It adds an attack path and DNS already covers the need.
- **Go for client and server.** One static binary is the easiest thing to give a volunteer.

## Open items

- The name.
- Tuning: the size cap, the weight cap `C`, the swap margin `N`, the liveness window, the poll interval.
- Signed dataset lists.
- Testing copies instead of trusting reports.
- A way for a provider or operator to force immediate deletion.
