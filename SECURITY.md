# Security: what ChorusDB checks, and what it does not

ChorusDB is an experimental research preview: not finished, and still
changing. Read this page before running it anywhere but among machines
you trust.

## In short

| Question | Answer today |
|---|---|
| Can another node, or anything on the network path, give me wrong bytes? | **No.** Every block is checked against its name (a BLAKE3 hash) before it is used. |
| Can anyone make my node follow a version the serving program did not sign? | **No.** The current version is a small record signed with the swarm's key, and a node never goes back to an older one. |
| Can a stranger change the data? | **No**, unless the operator starts `chorusdb serve --open`. Every change must be signed by a writer the operator allowed. |
| Can a stranger read the data? | **Yes**, if they can reach a node or the serving program. Reading has no logins. |
| Does a private bucket stay private behind a swarm? | **No.** Whoever can reach a node can read what that node fetched, with or without a key to the bucket. The keys themselves stay on each machine (section 3). |
| Can anyone put files into my node? | **Only programs on the same machine.** What they hand over is in no version, and readers find it only by its hash (section 3). |
| Is anything encrypted on the network? | **Almost nothing.** Only a node's reads from an `https://` address the files were left at (section 3). Between ChorusDB's own programs, and between a node and DuckDB, nothing is. |
| Can a misbehaving node waste other nodes' time? | **Yes.** It cannot make them wrong, only slower. |
| Can I be given old data without noticing? | **Only if you allow it.** A node started with `--keep-reading` goes on with the newest version it knows while the main system cannot be reached, and marks those answers (section 1). |

Put together: ChorusDB protects what the data **is** and who may
**change** it. It does not protect who may **read** it. Keep it on a
private network or a VPN if the data is not public.

## 1. What a reader can rely on

A node is started with one thing it trusts: the swarm's public key
(`--key`). Everything else is checked against it, whoever sent it:

```
swarm key ─▶ signature on the current version ─▶ name of the list of files
          ─▶ name of each file's list of blocks ─▶ name of each block ─▶ bytes
```

- A name is the hash of the bytes it names. A block whose hash does not
  match is thrown away and asked for elsewhere. It is never served to
  DuckDB or passed on to another node.
- A node moves to a new version only if the signature is valid and the
  version number is higher than the one it has.
- One version covers every file. A query that reads through
  `/v/<number>/…` sees exactly that version, however many changes are
  published while it runs.
- An answer from `/latest/` is from the newest version there was when the
  question was asked. Only the serving program can vouch for that. While it
  cannot be reached, a node answers `/latest/` with an error. It does the
  same if the serving program names an older version than the node goes by,
  which happens when its folder was put back to an older state.
- **The exception is `--keep-reading`.** Such a node then answers with the
  newest version it knows, and adds the header `Chorusdb-Unconfirmed`. The
  data is still signed and checked, and the node never goes back to an
  older version than it has answered with. But whoever can keep a node from
  reaching the serving program can keep it from learning that there is a
  newer version. DuckDB and Polars do not show the header.

The checking code is the crate `chorusdb-core`. It does no input or
output and depends only on `blake3` and `ed25519-dalek`.

## 2. Who may change the data

Nobody but the operator, until the operator says so.

- `chorusdb serve <folder>` publishes the folder it is started with.
  Whoever can start the program on that machine owns the store.
- Every later change arrives over the network: `publish`, `add`,
  `replace`, `rm`. Each writer has their own Ed25519 key
  (`chorusdb keygen`). The operator puts the public half on the list
  (`chorusdb allow`), and takes it off again with `chorusdb deny`. The
  running program follows the list within a second.
- A writer signs **every upload** and **every commit**. The origin keeps
  a block only if a listed writer signed for it, so a stranger cannot
  fill its disk. The coordinator signs a new version only if a listed
  writer signed the request. It checks the list a second time at the
  moment of signing, so a writer taken off the list mid-change gets
  nothing.

### What a writer's signature covers

| Request | Signed bytes |
|---|---|
| Upload one block | `"SWU1"`, the swarm's public key (32 bytes), the block's name (32 bytes) |
| Commit a version | `"SWC1"`, the swarm's public key (32 bytes), the version it was made on (8 bytes), the name of the new list of files (32 bytes) |

So a signature is good for one request in one swarm:

- It cannot be moved to another swarm, because the swarm's key is in the
  signed bytes.
- An upload signature cannot be used as a commit, or the other way
  round, because the first four bytes differ. Neither can pass for the
  serving program's own signature on a version (`"SWH1"`).
- Sending a captured request again changes nothing. A block is stored
  once under its name. A commit names the version it was made on, and
  that version is current at most once.
- The origin works out a block's name from the bytes it received, then
  checks the signature against that name. A signature for one block does
  not let different bytes in.

### What it does not cover

- **`chorusdb serve --open` switches the list off.** Anyone who can
  reach the serving program can publish. Use it only where every machine
  is trusted, or for trying things out.
- **A listed writer can do anything a writer can do**: replace every
  file, or fill the store. There are no per-file permissions and no
  limit on size. The serving machine keeps every old version, and a node
  that read one since it started still answers for it at
  `/v/<number>/`, so a bad change can be read past there, but it is not
  undone automatically.
- **The `history` file is the operator's own record** of who asked for
  each version. Readers cannot check it: the signed version record does
  not name the writer.
- **A stolen writer key works until the operator runs `deny`.** The key
  file is readable only by its owner and is not protected by a
  passphrase.

## 3. What is open, on purpose or not yet closed

- **Reading.** Any program that can reach a node's HTTP address, a
  node's peer port or the origin can fetch any block of any version. A
  node's HTTP address listens on `127.0.0.1` unless told otherwise. The
  peer ports and the serving program listen on all addresses.
- **Files handed over** (`chorusdb hand`). A node takes files from
  programs on its own machine, without a key: any user of that machine can
  do it. It refuses requests from other addresses, also when `--http` lets
  others read. A web page open in a browser on that machine cannot do it
  either: the browser asks the node first, and the node does not agree; and
  it refuses what was sent to a host name other than `localhost`, because a
  page can have its own name lead there. A program that passes requests on from
  elsewhere (a reverse proxy, a tunnel) counts as being on the machine: do
  not let one pass on `PUT`.
  - *What it can do:* fill the node's cache, where older blocks then go.
    Very many tiny files also take some memory, in the node and in the
    serving program: that is not limited. It changes no version, writes nothing to the origin and
    cannot replace what a name stands for: a node works out every name
    from the bytes it received.
  - *What a reader can rely on:* the address of a file contains the hash
    of its list of blocks. The reader gets exactly the file that was
    handed over, or an error. It is not signed. Whether to trust what is
    in it depends on who gave you the address.
  - *What is not sent:* `chorusdb hand` and the Python helper refuse files
    in a store's folder, where the swarm's key lies, also through a link.
    The node itself sees only bytes: a program that sends it such a file by
    other means is not stopped.
  - *Who can read it:* whoever can reach a node and knows the address. No
    list shows it, but the hash crosses the network unencrypted, so an
    address is not a password.
- **No encryption in transit.** Blocks and messages cross the network in
  the clear. Wrong bytes are caught by the checks above. Eavesdropping
  is not prevented.
- **Nodes are not identified.** Any program can register as a node, say
  it holds blocks it does not hold, or stop answering. Other nodes then
  lose time: they ask it, get nothing or a block that fails its check,
  and ask elsewhere. They never use wrong data.
- **A node says itself where it is, and is believed.** One that has moved
  tells the serving program and, while that cannot be reached, the other
  nodes. Nothing proves that it is that node. So whoever can reach the
  serving program, or a node, can give it a wrong address for another
  node. Messages for that node can then get lost until it says again where
  it is, which it does when it gets no answers. This cannot make anyone
  accept wrong bytes or an unsigned version.
- **The serving program hands out the list of nodes**, with their
  addresses, to anyone who asks, so that nodes can find each other
  without it later. A node keeps that list in its cache folder.
- **The cache folder is not trusted.** What a node wrote down there about
  the version (`heads`, `swarm`) counts only with the swarm's signature,
  and every block is checked again when it is read. Someone who can write
  to that folder can put back an older state of it. A node that then starts
  while the serving program is out goes by that older version until it
  hears of a newer one.
- **Asking what the origin holds is open.** The message a writer uses to
  learn which blocks are missing (`Check`) needs no signature, so anyone
  who knows a block's name can learn whether the origin has it.
- **No defence against flooding.** A stranger can open connections and
  send requests. A single message is limited to 64 MiB, and an unsigned
  upload is dropped after it is read. Nothing limits how many arrive.
- **Nothing is ever erased.** A new version without a file does not
  remove that file from old versions, from the store or from other
  nodes' caches. ChorusDB cannot carry out a deletion that must really
  delete.
- **Keys cannot be rotated.** The swarm's key is the swarm's identity.
  If the serving program's `key` file is lost or stolen, the swarm has
  to be started again under a new key and every node told the new one.

### When the files stay at a web address (`serve --source`)

A swarm can be run so that the serving machine keeps only the lists and
nodes fetch the files from a web server or bucket (`docs/USAGE.md`,
section 3). The chain in section 1 is unchanged: a block fetched from
that address is checked against its name like any other, and a block
that does not match is refused and never passed on.

![What https:// protects in a swarm whose files stay in a bucket: only the link between a node and the bucket is encrypted; every block is checked everywhere](docs/charts/https_what_it_covers.svg)

What is different:

- **With an `https://` address**, the connection to that address is
  encrypted, and the server has to show a certificate for its name that
  leads back to a certificate authority the machine trusts: the
  machine's own list, or the file named in `SSL_CERT_FILE`. There is no
  option to skip that check. A server that fails it is sent no request.
  Whether a certificate was withdrawn after it was signed is not looked
  up. This protects the path between one machine and the address, and
  nothing more: the same bytes then travel between nodes, and from a
  node to DuckDB, unencrypted.
- **With an `http://` address**, anyone on the path can see which parts
  of which files a node fetches, and the bytes. Changing them on the way
  is caught by the check. Do not use this for data that is not public on
  that network.
- **`chorusdb index` trusts what it reads.** It reads each file over the
  network, and the names it works out are what the writer then signs.
  Over `http://`, someone who can change the bytes between the indexer
  and the address can get other content signed, and the swarm will serve
  it faithfully. Use an `https://` address, or run `index` on the
  machine that holds the files, or over a network you trust. This is the
  one place where plain HTTP weakens what a reader can rely on.
- **A machine that does not trust the server's certificate** fetches
  nothing at the address. Its node still reads blocks that other nodes
  hold, and checks each against its name: trust in the certificate is
  about where bytes may be fetched, never about which bytes are
  accepted.
- **A file changed at the address** stops being readable through the
  swarm until it is indexed again. Whoever can write to the bucket can
  therefore make files unreadable. They cannot make readers accept
  different content.
- **The serving program hands the address to anyone who asks**, without
  a login, like the rest of what it answers. Each node then sends
  requests to that address. Keep passwords and tokens out of the
  address: an address with a user name in it is refused, and one with a
  query string is refused.
- **Whoever starts the serving program chooses the address**, and a node
  believes it. A node started against a dishonest serving program could
  be made to send requests to an address of that program's choosing.
  The requests are plain `GET`s for files, and nothing the node holds is
  sent with them. A node's own `--source` overrides the address it is
  told. (For a node that signs in, see "Private buckets" below.)
- **The version is signed when the lists are there, not the blocks.**
  With an origin of its own, a version is signed only once the origin
  holds every block. Here nobody checks the files again after indexing,
  until a node reads them.
- **What the address is busy with is what nodes say** (with
  `--source-mbit`). Nodes are not identified, so a program can say it is
  fetching when it is not, and other nodes are then told "busy" and wait
  for a neighbour. They lose time, as with any node that does not
  deliver. A node that has nowhere else to get a block is never refused.

### Private buckets (`--sign-in`)

The files can be in a bucket that answers only signed requests. What
that protects, and what it does not:

- **The bucket no longer decides who reads.** Every node hands the
  blocks it holds to whoever asks, and so does everything else in this
  section. A person without a key to the bucket can read from a node
  what the node has read. Use this only where everyone who can reach
  the swarm may see the files.
- **Keys stay on the machine they belong to.** The swarm tells its nodes
  that signing in is needed, and the region, and nothing else. The
  serving program has no key, asks for none, and stores none. A node
  shows where its key is kept (the environment, or which file), never
  the key.
- **The secret half of a key is never sent.** A request carries the id
  and a signature made with the secret. The signature is for that
  request to that host, and a store accepts it for some minutes. A key
  that runs out comes with a session token, and that token is sent. Over
  `http://`, someone on the path can see the id, the token and the files.
- **A machine's key is used only where its owner said so.** Without
  `--sign-in`, a node or `index` that is told to sign in stops and says
  so. With it, the key is used at the address the serving program names,
  so a dishonest one could have a node ask another bucket that the same
  key opens. It would not get those files: it would have to know their
  hashes already for the node to accept and pass on a block. `--source`
  together with `--sign-in` fixes the address on the node's side.
  A key that can read this one folder and nothing else is better still.
- **Signed requests are not redirected.** If the server points
  elsewhere, the request ends there with a message.

## 4. Where the keys are

| Key | File | Who needs it |
|---|---|---|
| Swarm key, secret half | `<store>/key` on the serving machine, readable by its owner only | Nobody else. Whoever has it can sign versions. |
| Swarm key, public half | Printed by `chorusdb serve`; passed as `--key` | Every node and every writer |
| Writer key, secret half | `~/.chorusdb/writer.key` on the writer's machine, readable by its owner only | Only that writer |
| Writer key, public half | Printed by `chorusdb keygen`; one line in `<store>/writers` | The operator |

## 5. Cryptography used

Nothing here is home-made. Hashing is BLAKE3 (crate `blake3`).
Signatures are Ed25519 (crate `ed25519-dalek`), verified strictly.

TLS, used only to read files left at an `https://` address, is the crate
`rustls` (TLS 1.2 and 1.3, its default choice of ciphers) with
`aws-lc-rs` under it, which is Amazon's AWS-LC library. The machine's
list of trusted certificate authorities is read by
`rustls-native-certs`. These are in the program `chorusdb` only. The
checking code (`chorusdb-core`) uses none of them.

Requests to a private bucket are signed with HMAC-SHA-256 as Amazon
describes it ("AWS Signature Version 4"). The hashing is AWS-LC's,
reached through `rustls`; what is written here is the text that is
hashed.

There is no other cryptography in the project.

## 6. Reporting a weakness

Please report a suspected weakness privately, not in a public issue:
use "Report a vulnerability" under the repository's Security tab. Say
what you did, what you expected and what happened. This is an
experimental research preview kept by a small team, so there is no
promised response time.
