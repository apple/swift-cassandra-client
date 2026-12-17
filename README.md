# Swift Cassandra Client

CassandraClient is a Cassandra client in Swift. The client is based on [DataStax Cassandra C++ Driver](https://github.com/datastax/cpp-driver), 
wrapping it with Swift friendly APIs and data structures.

CassandraClient exposes a Swift concurrency based API.

## Usage

### Creating a client

For work with a bounded scope, `withClient` creates a client, runs it for the duration of the closure, and shuts it
down when the closure returns or throws:

```swift
let configuration = CassandraClient.Configuration(...)
try await CassandraClient.withClient(configuration: configuration) { client in
  let result: CassandraClient.Rows = try await client.query(...)
}
```

To own a client for longer, for example as a property, create it directly and run it. `CassandraClient` conforms to
swift-service-lifecycle's `Service`: `run()` connects, drives the client's background work, such as metrics polling, and shuts
the client down on graceful shutdown or when its task is cancelled:

```swift
let client = CassandraClient(configuration: configuration)
let serviceGroup = ServiceGroup(services: [client])
try await serviceGroup.run()
```

To stop the client, cancel the task that runs `run()`, or, when the client runs in a `ServiceGroup`, trigger the group's graceful shutdown. `run()` then shuts the client down and returns:

```swift
let running = Task { try await client.run() }
// ...
running.cancel()
try await running.value
```

The client connects when `run()` starts, and queries the configured keyspace. Requests made before then wait for it to connect, so a client created directly must be run. A request on a client that is never run keeps waiting until its task is cancelled.

### Querying another keyspace

Qualify the table name with its keyspace:

```swift
let result: CassandraClient.Rows = try await client.query("select * from other_keyspace.table ...")
```

If most queries target another keyspace, create a second client with that keyspace configured. Each client keeps its
own connections, so prefer qualified names where they suffice.

### Running result-less commands (e.g. insert, update, delete or DDL)

```swift
try await client.execute("create table ...")
```

### Running queries returning small datasets that fit in memory

Returning a model object, having `Model: Codable`:

```swift
let result: [Model] = try await client.query("select * from table ...")
```

Or using free-form transformations on the row:

```swift
let rows: CassandraClient.Rows = try await client.query("select * from table ...")
let values = rows.compactMap { row in row.column("column_name")?.int32 }
```

### Running queries returning large data-sets in pages

```swift
// Fetches `pageSize` rows at a time as the sequence is iterated
let rows: CassandraClient.PaginatedRows = try await client.query("select * from table ...", pageSize: 100)
for try await row in rows {
  // use `row` here; it is invalidated when the iteration advances
}
```

### Logging

Each request logs to the task-local `Logger.current`, so metadata bound with swift-log's `withLogger` reaches the
client's log records. To use a different logger, bind it with `withLogger` around the requests:

```swift
try await withLogger(logger) { _ in
  try await client.execute("create table ...")
}
```

An `Encryptor` keeps the logger it was created with, which defaults to `Logger.current` at creation.

### Metrics

While `run()` runs, the client publishes the driver's metrics as swift-metrics gauges every `metricsPollInterval`. Bootstrap the metrics backend before `run()` starts: the poller does not start otherwise.

## TLS

TLS is off by default (`transportSecurity` is `.plaintext`). To turn it on, set `transportSecurity` to `.tls(_:)` and give it the certificates to trust, as `X509.Certificate` values from [swift-certificates](https://github.com/apple/swift-certificates):

```swift
  var configuration = CassandraClient.Configuration(...)
  var tls = CassandraClient.Configuration.TLS(trustedCertificates: [try Certificate(pemEncoded: caPEM)])
  configuration.transportSecurity = .tls(tls)
```

To present a client certificate, set `clientCredentials` to the certificate chain, the client certificate first, and its private key as a `Certificate.PrivateKey`. The key must not be encrypted: decrypt it before you read it.

```swift
  tls.clientCredentials = try .init(
      certificateChain: [try Certificate(pemEncoded: clientPEM)],
      privateKey: try Certificate.PrivateKey(pemEncoded: keyPEM)
  )
  configuration.transportSecurity = .tls(tls)
```

Certificates must be strict DER encodings, as `X509.Certificate` requires. A certificate that only looser parsers accept is refused when it is read.

### If you are upgrading

As of 0.13.0 the client verifies both the certificate chain and the server's identity, so a configuration that worked before can start failing two ways. A certificate that doesn't name the address the client connects to fails with `tlsIdentityMismatch`, "Peer certificate subject name does not match". An empty `trustedCertificates` fails with `tlsInvalidPeerCert` and an X509 reason such as "unable to get local issuer certificate". Also, `verifyFlag`'s `.default` case has been removed; use `.noHostnameVerification` (named `.peerCert` in earlier versions) for the previous behavior. A configuration file that still sets the old `ssl.verifyFlag` key now throws when it is read, naming `tls.certificateVerification`, rather than being accepted.

### What is verified

For every option except `none`, certificates are checked against `trustedCertificates` only. The driver never falls back to the system trust store, so leaving it empty makes verification fail.

By default (`ipAddressVerification`) the client also checks that the certificate belongs to the node it connected to, by matching that node's IP address against an `iPAddress` subject alternative name. For the node reached through a contact point, that is the contact point's resolved address. For nodes discovered from the cluster, it is their `system.peers` `rpc_address`, which need not be a configured contact point.

To match hostnames instead, set `fullVerification` and turn on `hostnameResolution`, which is what lets the driver work out a hostname per node. Note that `TLS` is a struct, so it has to be assigned back to the configuration after being changed:

```swift
  tls.certificateVerification = .fullVerification
  configuration.transportSecurity = .tls(tls)
  configuration.hostnameResolution = true
```

Setting `fullVerification` without `hostnameResolution` throws when the cluster is built, rather than failing later on every connection.

Hostname matching uses the name reverse DNS returns for each node's address, not the hostname configured as a contact point. The driver resolves contact points to addresses before it connects, so the string you configured is never the one matched, and each node's certificate has to carry the name its address reverse-resolves to. A node with no PTR record resolves to its own numeric address, which then fails the subject match and reports the same "Peer certificate subject name does not match" as a certificate naming the wrong address. Check what reverse DNS returns for each node before changing any certificates.

`noHostnameVerification` checks the certificate is valid but not which host it belongs to, and accepts a certificate issued for any host. `none` accepts any certificate at all. The client logs a warning when it connects with either.

## DataStax Driver and libuv

The library depends on [the DataStax driver](https://github.com/datastax/cpp-driver) and 
[libuv](https://github.com/libuv/libuv), which are included as git submodules. Both of them 
have source files that are excluded in `Package.swift`.

### DataStax driver

The git submodule is under `Sources/CDataStaxDriver/datastax-cpp-driver`. To update, 
do `git fetch` then checkout the desired [tag/release](https://github.com/datastax/cpp-driver/releases). The 
driver's config files are located in `Sources/CDataStaxDriver/extras`.

### libuv

The git submodule is under `Sources/Clibuv/libuv`. To update, do `git fetch` then checkout 
the desired [tag/release](https://github.com/libuv/libuv/releases). Note that `include` 
and `uv.h` in `Sources/Clibuv` are symlinked to the corresponding directory/file in `Sources/Clibuv/libuv`.

## Development Setup

The library's tests require running a Cassandra database.

With docker (takes about 1 minute to be ready to accept connections):

```bash
$ docker run --name cassandra -p 127.0.0.1:9042:9042 -d cassandra:3
```
