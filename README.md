<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/TabularisDB/tabularis/main/.github/assets/banner-dark.png" />
    <img src="https://raw.githubusercontent.com/TabularisDB/tabularis/main/.github/assets/banner-light.png" alt="tabularis — the database client your AI agent can actually use" width="600" />
  </picture>

  <br/>

  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/TabularisDB/tabularis-mongodb-plugin/main/assets/mongodb-documentdb-banner-dark.png" />
    <img src="https://raw.githubusercontent.com/TabularisDB/tabularis-mongodb-plugin/main/assets/mongodb-documentdb-banner-light.png" alt="MongoDB and Amazon DocumentDB" width="600" />
  </picture>
</div>

# tabularis-mongodb-plugin
<p align="center">

![](https://img.shields.io/github/release/tabularisDB/tabularis-mongodb-plugin.svg?style=flat)
![](https://img.shields.io/github/downloads/tabularisDB/tabularis-mongodb-plugin/total.svg?style=flat)
![Build & Release](https://github.com/tabularisDB/tabularis-mongodb-plugin/workflows/Release/badge.svg)
[![Discord](https://img.shields.io/discord/1502944695808950282?color=5865F2&logo=discord&logoColor=white)](https://discord.com/invite/K2hmhfHRSt)

</p>

A [MongoDB](https://www.mongodb.com/) and [Amazon DocumentDB](https://aws.amazon.com/documentdb/) plugin for [Tabularis](https://github.com/debba/tabularis), the lightweight database management tool.

This plugin enables Tabularis to connect to any MongoDB instance, MongoDB Atlas and Amazon DocumentDB 4.0 or later, and provides collection browsing, document-level CRUD, index management, and aggregation pipeline execution through a JSON-RPC 2.0 over stdio interface.

**Discord** - [Join our discord server](https://discord.com/invite/K2hmhfHRSt) and chat with the maintainers.

## Table of Contents

- [Features](#features)
- [Connection Configuration](#connection-configuration)
  - [SSH tunnels](#ssh-tunnels)
  - [Amazon DocumentDB](#amazon-documentdb)
- [Supported MongoDB Data Types](#supported-mongodb-data-types)
- [Installation](#installation)
  - [Automatic (via Tabularis)](#automatic-via-tabularis)
  - [Manual Installation](#manual-installation)
- [How It Works](#how-it-works)
- [Query Syntax](#query-syntax)
- [Supported Operations](#supported-operations)
- [Building from Source](#building-from-source)
- [Development](#development)
- [Changelog](#changelog)
- [License](#license)

## Features

- **Connection** — Connect through legacy host/port fields or a full `mongodb://` or `mongodb+srv://` URI, including MongoDB Atlas, replica sets, multi-host deployments, and driver options.
- **Amazon DocumentDB** — A connection profile with TLS, Amazon's certificates and AWS IAM authentication, directly or through SSH and AWS SSM.
- **Collection Browsing** — List databases, collections, and infer schema by sampling documents.
- **Schema Inference** — Automatically detects field names and BSON types by sampling up to 100 documents per collection.
- **Index Inspection** — List collection indexes with name, columns, uniqueness, and primary flag.
- **Query Execution** — Run read (`find`, `findOne`, `aggregate`, `count`) and write (`insertOne`, `updateMany`, `deleteMany`, `createIndex`, `drop`, and more) commands using MongoDB shell syntax.
- **Inline Editing** — Insert, update, and delete documents directly from the Tabularis data grid, keeping the BSON type each field already uses.
- **ObjectId Handling** — Automatically converts string primary key values to `ObjectId` when filtering by `_id`.
- **DDL-equivalent Generation** — Generates MongoDB shell commands for `createCollection`, `createIndex`, `$rename`, and more.
- **Cross-platform** — Pre-built binaries for Linux (x86_64, aarch64), macOS (x86_64, aarch64), and Windows (x86_64).

## Connection Configuration

The plugin supports two connection formats:

- **Full URI** — Pass `connection_uri` with either the `mongodb://` or `mongodb+srv://` scheme. The URI is forwarded to the official MongoDB driver, preserving Atlas DNS discovery, multiple hosts, replica-set settings, TLS settings, authentication options, and other query parameters. When present, the full URI takes precedence over legacy fields.
- **Legacy fields** — Existing `host`, `port`, `user`, `password`, and `database` connection fields remain supported. The plugin assembles them into a standard MongoDB URI, so existing Tabularis connections continue to work.

The server looks for the user in the database the URI names, or in the first selected one with the legacy fields. If the user was created in another database, often `admin`, set **Authentication database** in the connection form. An `authSource` in the URI wins.

The selected database can be supplied by the request `schema`, by the connection's `database` field (as either a string or an array), or by the URI path. If none is provided, the plugin uses `admin`.

Sending `connection_uri` requires the Tabularis host support introduced by [TabularisDB/tabularis#495](https://github.com/TabularisDB/tabularis/pull/495). Older Tabularis versions can continue to use the legacy connection fields.

### SSH tunnels

The manifest declares the `socks5_proxy` capability, so when SSH is enabled for a connection, Tabularis opens a SOCKS5 proxy over the SSH connection and passes it to the plugin as `socks5_proxy_host` and `socks5_proxy_port`, plus `socks5_proxy_username` and `socks5_proxy_password` when the proxy requires authentication. The plugin adds these to the URI as `proxyHost`, `proxyPort`, `proxyUsername` and `proxyPassword`. Every node the driver connects to, including replica-set members it discovers, then goes through the tunnel, and the SSH server resolves node hostnames. This requires a Tabularis version with SOCKS5 tunnel support ([TabularisDB/tabularis#1449](https://github.com/TabularisDB/tabularis/issues/1449)).

Limitations:

- **SRV and TXT lookups stay local.** For `mongodb+srv://`, the driver resolves the SRV and TXT records with the local DNS resolver before it connects. If those records are only published inside the private network, discovery fails; use a `mongodb://` seed list instead.
- **Proxy options in the URI conflict with SSH.** If the URI already sets `proxyHost`, `proxyPort`, `proxyUsername` or `proxyPassword` while SSH is enabled, the connection fails with an error instead of bypassing the tunnel. Remove the proxy options or disable SSH.

### Amazon DocumentDB

Paste the cluster endpoint as the connection string and choose **Amazon DocumentDB**
under **Connection profile**:

```text
mongodb://my-cluster.cluster-abc123.eu-west-1.docdb.amazonaws.com:27017/shop
```

Enter the **Database username** and **Database password** in the form: Tabularis stores
the password in the system keychain, and special characters need no encoding. This needs
Tabularis 0.36.0 or later. A username and password in the connection string also work;
the form fields win when you fill them in.

<img src="https://raw.githubusercontent.com/TabularisDB/tabularis-mongodb-plugin/main/assets/documentdb-connection.png" alt="Connection form with the Amazon DocumentDB profile, AWS IAM authentication and a named AWS profile" width="700" />

The profile sets what DocumentDB needs and the connection string leaves out:

| Setting | Value | Why |
|---|---|---|
| `tls` | `true` | Clusters require TLS by default |
| `tlsCAFile` | Amazon's certificate bundle, included in the plugin | The certificates are signed by Amazon's own authority |
| `retryWrites` | `false` | Before 8.0.2, updating or deleting one document fails with it on |

Options you write in the connection string win. If TLS is turned off on your cluster,
add `tls=false`. `replicaSet` and `readPreference`
are not set: add them there if you need them. If every host ends in
`.docdb.amazonaws.com`, the settings also apply without choosing the profile.

#### AWS IAM authentication

Choose **AWS IAM** and leave the username and password out of the connection string.

- **Named AWS profile** reads a profile from your AWS configuration, including IAM
  Identity Center (SSO), AssumeRole and `credential_process` profiles. For SSO, run
  `aws sso login --profile <name>` first.
- **Temporary AWS credentials** takes an access key ID, a secret access key and a
  session token. Tabularis stores them in the system keychain. This needs
  Tabularis 0.36.0 or later.

IAM authentication needs an instance-based cluster with engine 5.0. Create the
database user in `$external`, connected as the primary user:

```js
use $external
db.createUser({
  user: "arn:aws:iam::123456789012:role/my-role",
  mechanisms: ["MONGODB-AWS"],
  roles: [{ role: "readWrite", db: "shop" }]
})
```

For an IAM Identity Center role, leave the path out of the ARN. Use
`arn:aws:iam::123456789012:role/AWSReservedSSO_<name>_<id>`, not
`role/aws-reserved/sso.amazonaws.com/...`: with the path, the login fails with
`Authentication failed`.

#### Reaching the cluster

Clusters are only reachable from inside their VPC. Besides a VPN, **Connect via**
offers:

- **SSH** — as described in [SSH tunnels](#ssh-tunnels).
- **AWS SSM** and **Kubernetes** — Tabularis forwards a local port to the endpoint in
  the connection string. The plugin sends every connection through that port and still
  checks the certificate against the name of the cluster. It talks to that endpoint
  only: extra hosts, `replicaSet`, `directConnection` and proxy options are ignored.
  Kubernetes uses the same mechanism as SSM but has not been tested.

These two routes work with the Amazon DocumentDB profile only.

If your VPN or your own tunnel gives access to the cluster endpoint but not to the
instances behind it, add `directConnection=true` to the connection string.

#### Supported versions

| Engine | Status |
|---|---|
| 8.0 | Tested on 8.0.2 with a username and password |
| 5.0 | Tested on 5.0.0, including IAM |
| 4.0 | Tested on 4.0.0 with a username and password. See the note below |
| 3.6 | Not supported |
| Elastic clusters | Not tested |

The MongoDB driver no longer accepts the protocol version engine 4.0 reports, although
the server understands every command this plugin sends. For 4.0 only, the plugin opens
the encrypted connection itself, checks the certificate, and corrects that number.
`tlsInsecure`, `tlsAllowInvalidCertificates` and `tlsCertificateKeyFile` are refused there.

The server rejects what an engine version lacks. On 4.0 and 5.0 that includes `$facet`,
`$merge`, `$unionWith`, `$vectorSearch` and correlated `$lookup`. See
[Supported MongoDB APIs](https://docs.aws.amazon.com/documentdb/latest/devguide/mongo-apis.html).

## Supported MongoDB Data Types

| Category | Types |
|---|---|
| **Numeric** | Int32, Int64, Double, Decimal128 |
| **String** | String |
| **Date/Time** | Date |
| **Binary** | Binary |
| **Other** | Boolean, ObjectId, Array, Object |

## Installation

### Automatic (via Tabularis)

If your version of Tabularis supports plugin management, the MongoDB plugin can be installed directly from the application.

### Manual Installation

1. Download the latest release for your platform from the [Releases page](https://github.com/debba/tabularis-mongodb-plugin/releases).
2. Extract the archive.
3. Copy `tabularis-mongodb-plugin` (or `tabularis-mongodb-plugin.exe` on Windows), `.tabularium` and the `ui` folder into the Tabularis plugins directory:

| OS | Plugins Directory |
|---|---|
| **Linux** | `~/.local/share/tabularis/plugins/mongodb/` |
| **macOS** | `~/Library/Application Support/com.debba.tabularis/plugins/mongodb/` |
| **Windows** | `%APPDATA%\com.debba.tabularis\plugins\mongodb\` |

4. Restart Tabularis.

## How It Works

The plugin is a standalone Rust binary that communicates with Tabularis through **JSON-RPC 2.0 over stdio**:

1. Tabularis spawns the plugin as a child process.
2. Requests are sent as newline-delimited JSON-RPC messages to the plugin's `stdin`.
3. The plugin connects to MongoDB using the official Rust driver and writes responses to `stdout`.

Connection state is pooled per URI and DocumentDB profile — the same `Client` instance is reused for all operations within a session.

## Query Syntax

The `execute_query` method accepts two formats:

### MongoDB Shell Syntax (recommended)

```js
// Find documents
db.users.find({"age": {"$gt": 18}})

// Find with projection
db.users.find({"active": true}, {"name": 1, "email": 1})

// Sort, skip and limit
db.users.find({"active": true}).sort({"created_at": -1, "name": 1}).skip(20).limit(10)

// Find first match
db.orders.findOne({"status": "pending"})

// Aggregation pipeline
db.orders.aggregate([
  {"$match": {"status": "shipped"}},
  {"$group": {"_id": "$customer_id", "total": {"$sum": "$amount"}}}
])

// Count documents
db.users.countDocuments({"role": "admin"})

// Write documents
db.users.insertOne({"name": "Ada", "age": 36})
db.users.updateMany({"active": true}, {"$set": {"role": "member"}})
db.users.updateOne({"name": "Ada"}, {"$set": {"age": 37}}, {"upsert": true})
db.users.deleteOne({"name": "Ada"})

// Collection and index management
db.createCollection("orders")
db.users.createIndex({"email": 1}, {"name": "idx_email", "unique": true})
db.users.dropIndex("idx_email")
db.orders.drop()
```

Arguments are read as the Mongo shell writes them. Keys do not need quotes, strings take
single or double quotes, and trailing commas, comments and regular expressions such as
`/^ana/i` are accepted:

```js
db.orders.find({ _id: ObjectId('65f0c0ffee0123456789abcd') })
db.orders.find({ status: 'shipped', created_at: { $gte: ISODate('2026-01-01') } })
```

| Type | Shell syntax | Extended JSON |
|---|---|---|
| ObjectId | `ObjectId('...')` | `{"$oid": "..."}` |
| UUID | `UUID('...')` | `{"$uuid": "..."}` |
| Date | `ISODate('2026-01-01')`, `new Date('2026-01-01T10:00:00Z')`, `new Date(1767225600000)` | `{"$date": "2026-01-01T00:00:00Z"}` |
| Int32 | `NumberInt(5)` | `{"$numberInt": "5"}` |
| Int64 | `NumberLong('5')` | `{"$numberLong": "5"}` |
| Decimal128 | `NumberDecimal('1.50')` | `{"$numberDecimal": "1.50"}` |

The other Extended JSON types work too. `ISODate` reads a time without a zone as UTC;
`new Date` needs the zone. A value that cannot be read is an error and nothing is run.

`.sort()`, `.skip()` and `.limit()` can follow a `find(...)`; result pages stay
inside the window they select. `.toArray()` and `.pretty()` are accepted and change
nothing. Any other text after the call, including a second statement, is an error
and nothing is run. To sort or limit an aggregation, use pipeline stages.

Options are read where the driver supports them: `upsert` and `arrayFilters` on
updates, `upsert` on `replaceOne`, `allowDiskUse` on `aggregate`, and the index
options of `createIndex`. Any other extra argument is an error.

### SQL-like (for table browsing)

When Tabularis browses a collection it sends `SELECT * FROM collection_name`.
The plugin automatically converts this to `find({})` on the named collection.
Deleting a collection from the explorer sends `DROP TABLE collection_name`, which
the plugin runs as a collection drop.

### Read-only mode and MCP approval

The plugin tells Tabularis what each query does (`classify_query`), so plain reads
run over MCP without approval and work on a connection in **Read-only mode**:

| Kind | Queries |
|---|---|
| `select` | `find`, `findOne`, `count`, `countDocuments`, `estimatedDocumentCount`, `aggregate` made only of known reading stages, `SELECT * FROM collection` |
| `write` | inserts, updates, replaces, deletes, `aggregate` with `$out` or `$merge` |
| `ddl` | `createCollection`, `createIndex`, `dropIndex`, `drop`, `DROP TABLE` |
| `unknown` | anything else: text that cannot be parsed, more than one statement, stages not known to be reads, server-side JavaScript (`$where`, `$function`, `$accumulator`) |

MongoDB has no read-only session, so `execute_read_only_query` enforces this in the
plugin: it refuses every statement that is not a `select`, and the statement it
checked is the one it runs. For a guarantee from the server itself, connect with a
user that only has the `read` role.

## Supported Operations

| Method | Description |
|---|---|
| `test_connection` | Ping the MongoDB server |
| `get_databases` | List all databases |
| `get_schemas` | Returns `[]` (MongoDB has no schemas) |
| `get_tables` | List collections in the current database |
| `get_columns` | Infer fields and types by sampling documents |
| `get_foreign_keys` | Returns `[]` (no FK constraints in MongoDB) |
| `get_indexes` | List indexes for a collection |
| `execute_query` | Run shell-syntax read and write commands with pagination |
| `execute_read_only_query` | Run a query only if it is a read |
| `classify_query` | Report whether a query is a `select`, `write`, `ddl` or `unknown` |
| `insert_record` | Insert a new document |
| `update_record` | Update a single field, located by the primary key map sent by the host |
| `delete_record` | Delete a document, located by the primary key map sent by the host |
| `get_schema_snapshot` | Full schema dump (all collections + inferred columns) |
| `get_all_columns_batch` | Inferred columns for all collections |
| `get_all_foreign_keys_batch` | Returns `{}` |
| `get_create_table_sql` | Generates `db.createCollection(...)` |
| `get_add_column_sql` | Returns a schemaless note |
| `get_alter_column_sql` | Generates `$rename` update command |
| `get_create_index_sql` | Generates `db.collection.createIndex(...)` |
| `get_create_foreign_key_sql` | Returns a not-supported note |
| `drop_index` | Drops a collection index |

## Building from Source

### Prerequisites

- [Rust](https://www.rust-lang.org/tools/install) (edition 2021)
- A running MongoDB instance (for integration tests)

### Build

```bash
cargo build --release
```

The binary will be located at `target/release/tabularis-mongodb-plugin`.

The connection form is a separate module and needs [Node.js](https://nodejs.org/) 24:

```bash
cd ui
npm ci
npm test
npm run build
```

### Install Locally

A convenience script is provided to build and copy the plugin to the Tabularis plugins directory:

```bash
./sync.sh
```

## Development

### Testing the Plugin

Two development binaries are included:

**Connectivity test** (requires a local MongoDB on port 27017):

```bash
cargo run --bin test
```

For a custom or authenticated server, load `MONGODB_URI` into the environment through your shell's secret-manager integration before running the command. Do not print or commit the URI.

**Simulated Tabularis integration test** (spawns the plugin and sends JSON-RPC requests via stdio):

```bash
cargo run --bin test_plugin
```

### Manual JSON-RPC test via shell

```bash
echo '{"jsonrpc":"2.0","method":"test_connection","params":{"params":{"host":"localhost","port":27017,"database":"test"}},"id":1}' \
  | ./target/release/tabularis-mongodb-plugin
```

### Tech Stack

- **Language:** Rust (edition 2021)
- **Database driver:** [mongodb](https://crates.io/crates/mongodb) v3 (official async Rust driver)
- **Serialization:** serde + serde_json + bson
- **Async runtime:** tokio
- **Protocol:** JSON-RPC 2.0 over stdio

## Image credits

See [assets/NOTICE.md](assets/NOTICE.md) for the logos.

## [Changelog](./CHANGELOG.md)

## License

Apache License 2.0
