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
- **Size cap**: The largest total size a dataset can have, including its escaped manifest and the bytes it stores. A single file whose content and manifest line exceed the cap becomes a dataset of its own. The operator sets it (starting value: 10 GB).
- **File cap**: The largest number of files a dataset can have. The operator sets it (starting value: 10,000).
- **Manifest**: A text file inside each dataset that maps file hashes to original file names.
- **Index**: The list of every active dataset's ID and name. Every client keeps a copy.
- **Seed**: The operator's machine that holds every dataset and uploads it to the first providers.
- **Live client**: A client that has polled the server within the liveness window (starting value: 24 hours).
- **Copy**: A dataset that a live client holds in full. The seed does not count as a copy.
- **Tested copy**: A copy from which the server has fetched a random piece and found it correct. See [Copy tests](#copy-tests).
- **Operator key**: The operator's signing key pair. Clients know the public half. The private half is never on the server.
- **Deletion order**: A dataset ID signed with the operator key. A client that receives one deletes that dataset at once.
- **Tracker**: A standard BitTorrent service that tells peers about each other.
- **DHT**: BitTorrent's peer discovery method that needs no tracker.

## Architecture

Elephant is one Go program with three main commands.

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
2. Packs the files into datasets, each at most one size cap in total and one file cap in number. The size counts the stored content once per hash plus the escaped manifest lines. A single file whose content and manifest line together exceed the size cap becomes a dataset of its own.
3. Builds one torrent per dataset and records the dataset in the database.
4. Places each dataset's files in the seed directory, one directory per dataset. Every directory holds every file its manifest names. Where two datasets hold identical content, their files are hard links to the same inode, so the operator stores the bytes once. The seed directory must therefore be on the same filesystem as the originals, and the originals must not be edited in place afterwards.

Ingest adds hard links only after a file has been hashed in full and never writes through an existing link. Incomplete work therefore never reaches a published dataset or another dataset's files.

The operator runs the tool again whenever the collection has new files. Existing datasets stay as they are, and paths they already record with the same hash are skipped. A new path goes into a new dataset, even when its content matches a file an older dataset holds: the new dataset contains those bytes too.

Deduplication happens within a dataset: two paths with the same content share one file in the torrent and two lines in the manifest. Across datasets, each torrent carries its own copy of the bytes. The operator's seed directories share them through hard links, and a dataset never depends on another dataset for its content.

The file cap keeps the .torrent file to about 1 MB, which is small enough to fetch from peers when the server is gone, and it limits the number of files on a provider's disk. A collection of very many small files reaches the file cap long before the size cap, and its datasets then hold little data each. The operator should pack such files into archives before ingest. Elephant does not do this.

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

Two names with the same content are two lines with the same hash, and the dataset holds those bytes once. A manifest names only files in its own dataset. Rebuilding a collection never needs another torrent.

### Dataset identity

A dataset's ID is the info hash of its torrent (BitTorrent's own hash of the torrent's content description). The client can therefore check any .torrent file it receives against the ID it was given.

The torrent's name is the collection name and a sequence number, e.g. `gutenberg-000042`. A torrent therefore says which collection it belongs to.

Torrents are BitTorrent v1 and public, with pieces of 4 MiB (starting value). They list the operator's tracker and also allow DHT. The tracker gives fast peer discovery. DHT keeps the swarm findable if the operator disappears.

## Client and server protocol

The client polls the server every few minutes. The server sets the interval in each response, and the client adds a random delay so that clients do not all poll at once.

Each poll carries the client's full state:

- A secret token that identifies the client. The client generates it at random on first run. A client the server has not seen before is registered by its first poll.
- The space the provider has allocated: the part left for dataset data, and the part kept for metadata and staging.
- The port on which the client's BitTorrent engine listens.
- Every dataset the client has on disk: its ID, how much of it is downloaded, and whether the server wanted it at the last poll.

The response carries:

- The complete list of datasets the server wants this client to hold.
- The hash of the current index.
- The operator's public key.
- The deletion orders for any datasets the client reported.

The client compares the wanted list with what it has and works out what to do. Because both sides send full state, a lost or repeated message cannot cause a wrong action.

The client downloads the .torrent file for a new dataset from the server over HTTPS.

### The index

The index is a text file with one line per active dataset: the dataset ID and the torrent name. At about 50 bytes per line, 10,000 datasets come to roughly 500 KB.

When the index hash in a response differs from the hash of the copy the client has, the client downloads the new index from the server and keeps it as `index` in its storage directory.

The index exists for the day the operator is gone. A dataset ID is enough for any BitTorrent client to find a dataset's swarm, so one provider's copy of the index leads to every dataset. See [Failure scenarios](#failure-scenarios).

### The operator key

Every server has an operator key. The operator creates the key pair once, with `elephant keygen`, and puts the public half in the server's configuration. The private half stays off the server. It is needed only to sign, and today the only signed message is the deletion order.

The client learns the key by trust on first use:

- The client stores the key from its first response in its storage directory.
- From then on it accepts a response only if the response carries the same key. It treats any other response as no response: it keeps its data, keeps seeding, and retries.
- The client never replaces the stored key because of something the server sent.

The provider can also write the key into the client's configuration. A key in the configuration replaces the stored one. A careful provider uses this to avoid trusting the first response. It is also the way to change the key: the operator announces the new key by other means, and each provider enters it.

Each signed message starts with a fixed label that says what it is, so a signature made for one purpose is never valid for another.

### Deletion orders

A deletion order is a dataset ID and a signature by the operator key. It is permanent.

The operator signs the order on the machine that holds the private key and adds it to the server's database. The server retires the dataset and, from then on, includes the order in the response to every client that reports the dataset.

The client checks the signature against the operator key. If it is valid, the client stops seeding the dataset and deletes it at once. The client ignores an order with a bad signature.

The server cannot make an order, because it does not hold the private key.

## Assignment

The server keeps three counts per dataset:

- **assigned**: the number of live clients whose wanted list contains the dataset.
- **complete**: how many of those report it fully downloaded.
- **tested**: how many of the complete copies are tested copies, with at most one per address (see [Copy tests](#copy-tests)).

When a client polls, the server:

1. Takes the client's current wanted list. If the server has no record of this client, it uses the list the client reported.
2. Removes datasets the operator has retired.
3. Fills the free space. It picks the dataset with the fewest assignments that fits, at random among equals, and repeats until nothing more fits. A count above the cap `C` (starting value: 20) is treated as `C`. One pick in ten ignores the counts and is random among all datasets that fit.
4. If the client was already full, tries one swap (see below).
5. Stores the new wanted list and returns it.

The fill uses `assigned`, which changes the moment the server hands a dataset out, so clients that poll at the same time do not all receive the same rare dataset.

The cap `C` and the random pick are the defence against false reports in the fill. Fake clients that all claim one dataset push it to the back of the queue. The random pick still gives it new copies, and the cap puts it level with every other dataset once those have `C` assignments.

Assignments are sticky. The server never moves a dataset off a client just to improve the picture, because every move costs a full download.

### Copy tests

A client report is only a claim. To test a copy, the server connects to the client as a BitTorrent peer, at the address the poll came from and the port the client reported. It requests one piece chosen at random and checks it against the hash in the .torrent file.

- A copy that passes is a tested copy until the test expires (starting value: 7 days), the client stops being live, or the client stops reporting the dataset as complete. The server then tests again.
- Each dataset counts at most one tested copy per address. An address is one IPv4 address or one IPv6 /48 block.
- The test needs only the .torrent file, so every server replica can run it.

A provider that the server cannot connect to is never tested. Its copies count for the fill, but not for swaps.

The test shows that a client can produce the data. It does not show that the client stores it, because a client could fetch the piece from another peer on demand.

### Swaps

A full network could never take new content, so one exception to stickiness exists. When a client is full, the server may replace one dataset X on it with a rarer dataset K, if all of these are true:

- X has at least `N` more tested copies than K has assignments (starting value of `N`: 3).
- K fits in the space X frees plus the space the client has free.
- The client has no wanted dataset that is still incomplete.

A swap is the only server action that removes a good copy, so X is measured in tested copies. A false claim alone therefore cannot make the server swap a dataset off honest providers.

The margin stops datasets from moving back and forth. The last condition stops a chain of swaps: without it, a full client would lose another complete dataset at every poll whilst the first replacement was still downloading. The server makes at most one swap per poll.

After every start, the server makes no swaps for two poll intervals, because a server that was down has stale client records. A server that starts with no client records at all, such as a new replica, makes no swaps for one liveness window. In both cases the counts are too low to trust until the live clients have polled.

### Capacity

The total size of a wanted list never exceeds the space the client declared. Dataset sizes are logical: a dataset counts at full size even when a file is shared with another dataset by a hard link. The client checks this itself and refuses a list that is too large: it keeps its current state and reports again at the next poll.

The space the provider allocates covers everything the client writes for that server: dataset data, .torrent files, the index, the engine's own records, and the private copies and temporary files used before a download or repair becomes a shared link. The client declares to the server only the part that is left for dataset data, and also reports the metadata and staging allowance and its stored index hash in its poll. When that allowance is present, the server fits sticky assignments and new picks to it as well as to the data budget, counting the index (with a staging copy unless the client already holds the current index), state, staging copies, and the actual torrent sizes of cached and assigned datasets. Older clients omit the allowance and get the data-only rules. Upgrade servers before clients because an updated client sends the new fields and an old server rejects them.

Logical sizes cover those temporary copies. Until a new dataset is verified and linked, its files occupy unshared space in full. A repair copy exists only for a file that is already linked in another dataset, and the logical total already counts that file twice. The quota therefore does not depend on which links exist.

## Client operation

Configuration is a file with one entry per server: the server URL, the space allocated, the storage directory, and upload and download rate limits. The operator's public key is an optional entry (see [The operator key](#the-operator-key)). After that the client needs no attention.

On each response, the client:

1. Checks the operator key. If it does not match, the client does nothing more with the response.
2. Carries out every valid deletion order.
3. Refuses the wanted list if it exceeds the allocated space.
4. For each wanted dataset it does not have: downloads the .torrent file, checks it against the dataset ID, and starts the download into `<storage directory>/<dataset ID>/`. It writes private files and does not share them until the dataset is complete and verified (see [Hard links](#hard-links)).
5. Marks every dataset it has that is no longer wanted. It keeps the data and keeps seeding it.
6. Deletes marked datasets only when it needs the space for wanted ones, starting with the one that has been marked longest. It keeps the sum of all stored dataset sizes, marked ones included, within the declared space.

A marked dataset that becomes wanted again is simply unmarked. Nothing is downloaded twice.

Step 6 is the answer to accidental deletion. A wrong wanted list, even an empty one, destroys nothing by itself. Data only goes when new data needs the room, or when the operator has signed a deletion order, which the server cannot do.

Two more rules protect the provider's disk:

- The client creates its storage directory and puts a marker file in it. It refuses to use a directory that has content but no marker.
- The only things it ever deletes are dataset directories inside that marked directory.

Disks damage data silently, and a provider would otherwise report a damaged dataset as complete forever. The client therefore checks its data again in the background, every piece of every dataset about once in 30 days (starting value). It reports a dataset with a failed piece as incomplete and downloads that piece again, following the repair rules below.

### Hard links

A file's path is its content hash, so identical content sits at the same relative path in every dataset that holds it. When a dataset starts, the client looks for each hash in its complete, verified local datasets. Before it requests any missing pieces, it copies verified local bytes into private files in the new dataset's staging directory and checks them against the torrent's piece hashes. The engine then asks peers only for pieces those files do not cover. After the whole dataset is downloaded and verified, the client replaces each file that matches another dataset with a hard link to that dataset's copy. The provider then stores the bytes once. Links never cross filesystems, so this works only within one storage directory. Each dataset stays complete when another dataset is deleted.

Hard links change what repairs must do. BitTorrent v1 pieces can span file boundaries, and the same file falls on different piece boundaries in different datasets because each dataset lays out its files in its own order. A piece write can therefore touch more than one file, and writing through a linked path would change another dataset's data. The client therefore never downloads or repairs into a shared path:

- A new download writes private files. It reuses verified local bytes by copying them into those private files before requesting missing pieces, and creates hard links only after the whole dataset is complete and verified.
- Before a repair writes a piece, the client breaks the link on every file the piece covers by replacing that path with a private copy. Files with no shared link can be rewritten in place.
- The client links identical files again only after the repaired dataset verifies, and only to another verified copy.

Deleting a dataset removes its links. A file's blocks return to the disk only when the last link to it is removed, so deleting a dataset may free less than its full logical size.

The client asks the router to open a port automatically (UPnP), so that providers on home connections can accept incoming peers where the router allows it.

## Dataset management

The operator has three actions:

- **Ingest** new files, which creates new datasets.
- **Retire** a dataset. The server drops it from every wanted list. Clients keep it until they need the space.
- **Delete** a dataset with a [deletion order](#deletion-orders). This also retires it. Clients delete it at their next poll.

To take one file out of a published dataset, the operator retires the dataset, removes the file from the collection directory, and runs ingest again. The remaining files are no longer in an active dataset, so ingest packs them into a new one. Providers add that new dataset as a separate torrent and reuse verified local bytes already on disk, so they request only the pieces they do not hold.

Retirement affects only the dataset and the collection that owns it. Other collections hold their own bytes for every file their manifests name, even when those bytes match files in the retired dataset. A provider may keep the retired dataset's links until it needs the space; bytes shared with an active dataset stay while that dataset remains.

## Server database

The server stores:

- Datasets: ID, collection, size, active or retired.
- Files: hash, size, and the datasets that hold each one.
- Names: the original names for each hash.
- Clients: token, address and port, allocated space, last poll time, wanted list, reported progress, and the time of the last passed copy test for each dataset.
- Deletion orders.

The first version uses SQLite.

## Replication and resilience

A second server needs the dataset records, the .torrent files, the deletion orders, and the operator's public key. Clients that connect to it report what they hold, and it rebuilds the client records from those reports. It runs its own copy tests.

## Failure scenarios

### A provider leaves

The provider stops polling. Once the liveness window has passed, the server no longer counts its datasets. Those datasets now have fewer assignments, so they move forward in the fill order. Providers with free space receive them, and full providers can receive them through a swap. The data comes from the remaining copies or from the seed.

A provider that comes back reports what it still holds and is counted again.

A dataset is lost only when every copy and the seed are gone.

### The server is down for a while

Clients keep their data, keep seeding, and keep retrying the poll. Nothing is added or removed until the server answers again.

### The operator is gone for good

Everything needed to rebuild the collections is on the providers: the data, the manifests inside the datasets, and the index. Nothing has to be saved from the operator beforehand.

1. Get the `index` file from any provider. Elephant has no channel for this once the server is gone, so a provider has to publish it by other means.
2. Download each dataset in the index with any BitTorrent client, using the magnet link `magnet:?xt=urn:btih:<dataset ID>`. The client finds peers through DHT and gets the torrent's description from them.
3. Read each dataset's `manifest`. For every line, copy the file at `<hash[0:2]>/<hash>` to `<collection>/<path>`. The collection name comes from the torrent name. Every file a manifest names is in the same dataset, so one dataset can be restored on its own.
4. Check each file: its SHA-256 hash must equal its file name.

A planned command, `elephant rebuild`, does steps 3 and 4 over a directory of downloaded datasets. It is not part of the first version. A manifest is input from the network, so the command refuses any path that is absolute or contains `..`, and it never overwrites a file it has already written. On a filesystem that ignores case, two names that differ only by case therefore stop the rebuild with an error.

To fetch one file, download only the `manifest` of each dataset, find the line with the name, and download that one file from its swarm.

Two limits apply. Only datasets that still have a reachable copy can be recovered, and a provider's index is only as recent as its last poll.

## Security considerations

- **The provider trusts the operator completely.** The provider stores and uploads whatever the operator selects, from the provider's own IP address. Each server entry in the configuration is a separate decision to trust that operator.
- **Anonymity is out of scope.** BitTorrent traffic is not hidden. The tracker and every peer see the provider's IP address. A provider who needs to hide it must put the client behind a VPN.
- **The server URL is fixed.** The server cannot tell clients to move to another URL. The operator can move the server with DNS.
- **A compromised server can still evict data.** It cannot delete directly, but it can assign new datasets that fill the space. A defence would be a dataset list signed with the operator key. This is not built, because the private key would then be needed at every ingest.
- **A compromised server cannot order deletion.** It does not hold the private key. A stolen private key is dangerous only together with a compromised server, because orders reach clients only in poll responses. A lost private key costs nothing but fast deletion.
- **The first response is trusted.** A client whose first poll reaches a compromised server stores the attacker's key, and the attacker can then delete what that client holds. When the operator has the server back, that client rejects every response until the provider enters the right key in the configuration. Clients that registered earlier are not affected.
- **The client token is a secret.** Anyone who knows it can report as that client.
- **Client reports are not verified.** Registration is free, so an attacker can run many fake clients. What they can and cannot do:
  - They cannot make the server swap a dataset off honest providers by claims alone. That needs tested copies, so it needs one real host per address that can supply pieces of the dataset.
  - They can claim a dataset and push it to the back of the fill order. The random pick limits this to a delay.
  - They can claim every dataset. With `C` such clients, all counts reach the cap and the fill becomes random.
  - On a network where every disk is full, they can accept a new dataset and never download it. Its assignment count stays high, no swap passes the margin, and the dataset gets no real copies for as long as the attack continues.

  The complete defence is to count only providers the operator has approved. This is not built. It is a change to the server only.

## Known weaknesses

- **A copy test is weak evidence.** It checks one piece, and a client can pass it by fetching that piece from another peer. It raises the cost of a false claim from one HTTP request to a host with its own address and some bandwidth.
- **Home routers.** Two providers behind NAT (the address translation in home routers) often cannot connect to each other. A dataset held only by such providers is less available than its assignment count says. The server cannot test these providers, so their copies never count for swaps, and a network with few reachable providers takes new content onto full disks slowly.
- **Uptime.** In the fill, a client that is online two hours a day counts the same as one that is always on.
- **A swap deletes before it downloads.** A full client must delete X to make room for K. If the download of K then stalls, the network has one copy of X fewer and nothing in return. The swap rule limits this to datasets with tested copies to spare.
- **A swap replaces one dataset.** A client full of small datasets can lack the room for a large one even after a swap.
- **Retirement is slow on provider disks.** A retired dataset stays on a provider until that provider needs the space. A deletion order is fast, but it reaches a provider only at its next poll, and a provider that never polls again keeps the data.
- **Small caps mean many torrents.** 100 TB at a 10 GB cap is 10,000 torrents for the seed to serve. How the BitTorrent engine behaves at that count is untested. The way out is a web seed: an HTTP URL in the .torrent file from which clients download as from a web server, so that a plain file server can replace the seed. The URL is outside the part of the .torrent file that determines the dataset ID, so it can be added later without a change to any dataset. The client leaves the engine's web seed support on for that day.
- **Hard links constrain placement and forbid in-place writes.** The seed directory must be on the same filesystem as the originals, and provider deduplication works only within one storage directory. A write through a shared link changes every dataset that links the file, so ingest and the client never edit a linked file in place.
- **Large files.** A file whose content plus its manifest line is larger than the size cap is one large dataset, and only a provider with that much space can hold it.
- **Small clients.** A provider with less space than the smallest dataset stores nothing.
- **No spread.** Nothing stops all copies of a dataset from being in one network or one country, and all collections have the same priority.

## Decisions and rejected alternatives

- **Datasets under a size cap** instead of assigning parts of a large torrent. Assigning parts would make rarity, reports, and assignment all work per file.
- **Self-contained immutable datasets** instead of datasets that share files across torrents and are replaced by successors. Sharing across torrents needs one common directory on the client, a scan of every manifest, and a "delete anything not listed" step, which is the most dangerous code a client could have. Identical bytes are reused only by hard links inside the operator's and provider's own directories, never by one torrent referring to another. The cost of this choice: a new dataset carries its own copy of content that older datasets also hold, and changing a published dataset publishes a replacement dataset. Providers copy verified local files into private staging and request only missing pieces for the replacement.
- **Fewest assignments first** instead of a random pick with weight `1 / (assigned + 1)`, or an exact knapsack solution. The weight is too flat for a large archive. In a simulation of 10,000 datasets with 5 assignments each and 100 new ones, 1,000 weighted picks put about 50 on the new datasets and left about half of them with none. Fewest first puts about 500 there and brings every new dataset to 5. A slightly imperfect fill of the space costs little, so no knapsack.
- **Tested copies for swaps only** instead of for the fill as well. A copy can be tested only hours after it is assigned, and until then every client that polled would receive the same dataset. Providers behind NAT are never tested, so the server would also keep making copies of data they already hold.
- **A copy test over BitTorrent** instead of a separate challenge protocol. The client needs no extra code, and the server needs only the .torrent file. A challenge that hashes dataset bytes with a fresh value needs the dataset itself on every server replica, and a client can pass it by relay as well.
- **No spare space for swaps** instead of keeping one size cap free on every provider so that K can arrive before X goes. That space would hold nothing for the whole life of the client, on every provider.
- **Full copies** instead of erasure coding (cutting data into coded parts, of which any sufficient number rebuilds the whole). Coding needs far less space for the same safety, but a stock BitTorrent client could no longer rebuild a dataset alone.
- **No packing of small files and no splitting of large ones in ingest.** Both add a container format that rebuilding must understand. The operator can pack files before ingest.
- **An embedded BitTorrent engine** instead of driving an external client such as Transmission. An external client is a second program the provider has to install and configure, and Elephant would have to coexist with torrents the provider manages by hand.
- **BitTorrent v1.** Every client speaks it. BitTorrent v2 adds SHA-256 piece hashes and pieces that line up with file boundaries, but v2 alone shuts out clients that speak only v1, and the engine's support for creating torrents that carry both versions is not finished. The known weakness of v1's SHA-1 is a contributor who prepares two versions of a piece with the same hash before ingest. The SHA-256 check in recovery catches that.
- **A key learned on first use** instead of a key the provider must copy into the configuration. The provider copies only a URL. The cost is the first-response risk in [Security considerations](#security-considerations).
- **A key for every server** instead of an optional one. A client that started without a key could never safely accept one later: a compromised server could send its own. An operator who starts without a key would have no fast deletion on any existing provider.
- **A full wanted list in each response** instead of add and remove commands.
- **Deleting only when space is needed, or on a signed order,** instead of deleting on the server's instruction.
- **No URL redirect.** It adds an attack path and DNS already covers the need.
- **Go for client and server.** One static binary is the easiest thing to give a volunteer.

## Open items

- The name.
- Tuning: the size cap, the file cap, the piece size, the weight cap `C`, the share of random picks, the swap margin `N`, the liveness window, the poll interval, the life of a copy test, and the period of the client's background check.
- Signed dataset lists.
- Copy tests in which the client opens the connection, so that providers behind NAT can be tested.
- Counting only operator-approved providers.
- An order, signed with the old key, that tells clients to change to a new operator key.
- Swaps that replace more than one dataset.
- A way for a provider to force immediate deletion.
