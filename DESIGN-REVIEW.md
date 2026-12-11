# Elephant design review

> **All recommendations are deferred.** They are not accepted design decisions.

**SYM-441** · Review of `DESIGN.md` at `4f1eddb` · 12 December 2026

> **Keep the architecture. Test recovery before building the client.** Even if volunteers retain every active torrent, they may lack the information needed to reconstruct the archive the operator published.

Elephant lets volunteers donate disk space to an archive. The operator groups files into immutable datasets, assigns each dataset to volunteers and supplies the original copy. Volunteers exchange the data over BitTorrent. The design has to work on the day the operator, its database and its original files disappear together.

The most expensive change would be to discover after deployment that every volunteer needed to keep different metadata. Start with the recovery format. The assignment policy can change later without republishing the archive.

## What survives the operator?

A **manifest** maps original paths to file hashes within a dataset. The **index** lists active datasets and their torrent identifiers. Volunteers keep a copy of the index. These two records carry most of the burden of recovery.

| Property | What recovery must establish | Current design |
|:---|:---|:---|
| **Integrity** | Each restored path contains the expected bytes. | File hashes support this check. Recovery must also verify the path mapping. |
| **Authenticity** | The operator published this inventory. | The operator signs deletion orders only. A replacement index can look consistent. |
| **Completeness** | The person restoring the archive can identify what is missing. | A surviving index lists datasets. A lost manifest can take the only list of original paths with it. |
| **Availability** | Enough volunteers can supply the bytes when needed. | Best effort. Assignments can stall and complete copies can be unreachable. |

A signature can establish who published a revision. It cannot prove that the newest revision survived or make a missing file available.

## Decisions before implementation

| Priority | Decision | Recommendation |
|:---|:---|:---|
| Critical | Which inventory can a stranger trust? | Sign each published index and number its revisions. |
| Critical | Can one collection depend on another? | Keep each dataset self-contained unless measurements justify shared storage. |
| High | How long should an unfinished download count? | Count it while it makes progress. |
| High | Which data gets space on a full network? | Prefer first copies while retaining a minimum number of tested copies elsewhere. |
| Medium | Who controls disk use and assignments? | Give providers the final say on space. Allow one active assignment server. |

---

## 1. Make recovery verifiable

### Sign the publication

A provider can hand someone an index after the operator disappears. The recipient can check that files match the hashes in the supplied manifests. Someone who substitutes both the inventory and the files can pass those checks.

**Publish a signed revision.** Give the index a format version, an increasing revision number and an unambiguous representation of every dataset identifier and name. Specify the encoding, escaping, collection names and sequence numbers. Sign the complete representation with the operator’s offline key.

1. Prepare and verify the seed files, torrents and manifests. Publish the new index only when all of them are ready. An interrupted publication must leave the previous revision usable.
2. Have clients keep the highest valid revision they have accepted. Reject older or invalid replacements. Check new assignments against that signed inventory.
3. During recovery, obtain the operator’s public key independently. Compare indexes from several providers and choose the highest valid revision available.

This adds a signing step to publication. The private key can stay off the server. An independently preserved public key is essential: a key supplied alongside an untrusted index proves little about its origin.

**Set the completeness boundary.** If the index lists only datasets, recovery can identify a missing torrent. To name every missing file when that torrent’s manifest is also gone, preserve a separate copy of the path inventory tied to the signed revision. Otherwise, promise dataset-level completeness only.

### Remove hidden dependencies between datasets

The operator currently stores each distinct file once across all active datasets. A later manifest can point to bytes held by an older dataset. That saves space, but it couples the lifetimes of two collections.

| Event | Collection A | Collection B |
|:---|:---|:---|
| Publish A | Dataset X holds the file. | |
| Publish B | X still holds the only bytes. | Dataset Y gives the same file a different name. |
| Retire X | X leaves the active index. | Y remains active and still needs X. |
| Lose the operator before the next ingest | No indexed source remains for the file. | Y downloads successfully. Restoring B fails. |

**For the first version, keep the bytes beside the manifest that names them.** Store identical content once within a dataset. Accept duplication across datasets. This lets a volunteer recover one collection without searching unrelated torrents.

Measure the extra storage on representative collections. If it is prohibitive, record dependencies explicitly and prevent retirement until every surviving reference has a replacement in the same published revision.

Two rules still need a decision:

- **New names only.** If all incoming files already exist, publish the new paths somewhere recoverable. A database entry alone disappears with the operator.
- **Changed contents at an existing path.** Two immutable manifests can assign different hashes to one path. For a strictly append-only first version, reject the conflict at ingest. If updates matter, specify which mapping wins in each revision. Never let download order decide.

### Limit what a compromised server can do

Signed deletion orders prevent the server alone from commanding immediate deletion. It can still replace wanted lists until clients reclaim the space occupied by legitimate data. An unsigned index also lets it replace the recovery inventory.

Restricting assignments to signed datasets blocks arbitrary replacements. A compromised server can still direct everyone to the same small subset of legitimate data. Document this remaining risk. Independent checks of assignment decisions would add substantial complexity.

Retirement stops new assignments. A signed deletion order reaches cooperating clients at their next poll. Neither action can recall copies from people who continue sharing a public torrent.

---

## 2. Keep assignments useful when disks fill up

The server counts **assigned** clients, **complete** downloads reported by those clients and **tested** copies that recently supplied a correct random piece. The operator’s original copy, called the seed, is separate.

### An assignment needs an expiry rule

A client accepts a dataset and then loses contact with its peers. It still polls the server every few minutes. The server counts the assignment indefinitely, and the unfinished download prevents that client from swapping other datasets.

**20 stalled clients can reach the default assignment cap with zero complete volunteer copies.** Random picks can still help if there is free space. On full disks, those assignments also work against the swap rule. Honest connectivity failures suffice.

Treat an unfinished assignment as a temporary reservation:

- Give a new download a grace period. Renew it when the client reports meaningful progress.
- When progress stops, stop counting the reservation. Keep partial data and let the client continue downloading. A repeated poll alone must not restart the grace period.
- Count a complete copy while the provider remains live. If an integrity check finds damage, treat the copy as incomplete again.

This can cause extra downloads. It also leaves room for dishonest progress reports. Its immediate purpose is to stop routine stalls from hiding unprotected datasets.

### A full network can reject new content forever

A swap replaces dataset X with dataset K. With the proposed margin of 3, X must have at least 3 more tested copies than K has assignments. Assume K fits and the client has finished every download.

| Tested copies of X | Assignments of K | Required for X | Result |
|---:|---:|---:|:---|
| 2 | 0 | 3 | First assignment blocked |
| 3 | 0 | 3 | First assignment allowed |
| 3 | 1 | 4 | Second assignment blocked |
| 4 | 1 | 4 | Second assignment allowed |

If every disk is full and every dataset has 2 tested copies, **no new dataset can enter through a swap** until conditions change. Hundreds of volunteers can still fall short because the server cannot test many home connections.

| Policy | What it protects | What it costs |
|:---|:---|:---|
| Keep the fixed margin | Existing redundancy | New content may remain on the seed indefinitely. |
| Prefer first copies above a safety floor | Coverage across the collection | Some existing datasets lose redundancy. |

I’d prefer coverage. Before giving an unprotected dataset its first copy, require a minimum number of tested copies of the displaced dataset to remain. Choose that minimum through simulation. Show the operator which datasets have no volunteer copy and whether size, stalled transfers or the safety floor blocks them.

A full client may need to delete X before downloading K. If K stalls, the network loses a copy of X without gaining K. Keep the one-swap limit and measure this failure before reserving spare space on every disk.

### What a copy test costs and proves

The server requests one random 4 MiB piece per test. For a 100 TB archive split into 10,000 datasets of 10 GB, one successful test per copy every 7 days gives these estimates:

| Weekly test load | 5 copies per dataset | 20 copies per dataset |
|:---|---:|---:|
| Volunteer copies | 50,000 | 200,000 |
| Piece data received | 195 GiB | 781 GiB |
| Average bandwidth | 2.8 Mbit/s | 11.1 Mbit/s |

*Calculated from copies × 4 MiB per week. Excludes connection overhead, unsuccessful attempts and retries. These are estimates, not measured traffic.*

A provider holding 90% of the pieces can pass about 90% of single-piece tests. If only one piece is missing from 10 GB, a random test has about a **0.04%** chance of finding it. A provider might also fetch a requested piece from another peer.

Keep the test as evidence of recent availability. A pass cannot establish that the volunteer stores an independent complete copy. Keep the client’s full background check for accidental damage, and check the seed too. The seed shares storage with the original files through hard links, so editing an original in place can damage both.

---

## 3. Put clear limits on server authority

### Respect a smaller disk allocation

A volunteer reduces the allocation from 100 GB to 50 GB. The server starts with the existing 100 GB wanted list. Its rules remove retired datasets but give no general rule for shrinking the list. The client refuses the oversized response and keeps its current state. The same exchange can repeat forever.

**The provider’s limit takes precedence.** The server must trim existing assignments to the new data budget before filling free space. The client must be able to reclaim space locally while the server is offline.

Budget for the growing index, torrent files, engine records and temporary writes. Verify replacement metadata and make room before starting the data transfer. Keep the existing rule that an empty wanted list alone does not delete data.

### Give one server authority to assign

A replacement server can rebuild client records from polls. If two servers independently approve swaps, each can rely on copies that the other has already agreed to remove.

Use one active server and a passive replacement. The replacement takes over only after the previous server has stopped assigning work. Keep the proposed pause on swaps while the replacement rebuilds its counts. Defer concurrent assignment until measurements justify coordination between servers.

When rebuilding from client reports, reject unknown dataset identifiers, duplicate entries and impossible sizes. A new client’s report is a claim, even when the server has lost its own records.

---

## 4. Test the design before building the daemon

### Recovery exercise

Prepare a small archive with duplicate content, new names, a changed path and a retired dataset. Keep an independent list of expected paths and hashes for scoring. Do not give that list to the recovery process.

Distribute the archive. Remove access to the operator’s database, original files, seed and tracker. Start with provider storage and an independently trusted public key. Repeat with a stale index, an altered index, a missing dataset and an interrupted retirement.

| Check | Evidence of success |
|:---|:---|
| **Integrity** | Every restored path matches its expected hash. Putting the correct bytes at the wrong path fails the check. |
| **Authenticity** | Recovery rejects a substituted inventory and chooses the highest valid revision supplied. |
| **Completeness** | Recovery reports missing datasets. If file-level completeness is promised, it names missing paths even when their manifest is gone. |
| **Availability** | Record which datasets volunteers can actually supply without the seed or tracker. Report unreachable data separately from corrupt data. |

Keep the proposed safeguards against absolute paths, parent-directory traversal and overwrites. Include names that differ only by case. A conflicting restore must fail clearly rather than silently lose a file.

### Assignment simulation

Run the current policy and the proposed changes against the same sequence of events over several simulated months. Vary disk sizes, intermittent connections, stalled downloads, unreachable providers, new publications and departures. Include a full network with exactly 2 tested copies per dataset.

| Measure | Decision it informs |
|:---|:---|
| Datasets with zero complete copies and zero reachable copies, counted separately | How much protection the reported counts represent |
| Time to first and second complete copy | Whether to favour coverage over the fixed margin |
| Datasets never assigned, grouped by reason | Whether size limits or assignment rules block publication |
| Transfer volume and copies lost to stalled swaps | Whether to reserve spare space |
| Unused donated space | Whether more complex packing or multi-dataset swaps are worth the cost |

The existing simulation compares how the server fills free space. Extend it through download, repair, replacement and departure. Compare policies before tuning the constants.

## What to keep

Retain immutable datasets, ordinary BitTorrent transfers and central assignment. Full-state polling lets either side recover from a missed exchange. Keeping unwanted data until space is needed protects volunteers from accidental empty responses.

One database and a passive replacement are enough for the first version. Defer erasure coding, which would require reconstructing files from coded fragments, and swaps that displace several datasets at once. Neither solves the missing inventory problem.

> **First milestone:** Recover a collection from volunteers alone, verify who published it and account for every missing item at the promised level of detail. Use that result to settle the publication format before distributing a long-lived client.

*Design review by a language model at the requester’s direction. The scenarios and calculations above evaluate the written proposal. No implementation or prototype was tested.*