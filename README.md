# MongoDB connector for Amazon Athena

This connector lets you query MongoDB with SQL from Amazon Athena. It runs as
an AWS Lambda function and uses the official MongoDB Java driver.

AWS publishes a connector for DocumentDB, but not one for MongoDB. This
connector also supports multi-tenant collections: collections such as
`orders_1`, `orders_2` and `orders_3` appear as a single table.

## Features

- Multi-tenant tables, with columns taken from the collection names
- Parallel reads, with up to `MAX_SPLITS` splits for each table
- Filter, projection and `LIMIT` pushdown
- Schema inference from a random sample of documents, or a schema from AWS Glue
- Credentials from AWS Secrets Manager
- Encrypted spill to S3 for large results
- Optional reads from replica set members in the same availability zone
- Java 25 runtime on arm64, with Lambda SnapStart
- Zstandard, Snappy or zlib wire compression, on by default
- Native MongoDB filters through query passthrough

## Deploying

You need the AWS SAM CLI and an S3 bucket for spilled results.

1. Build the deployment package.

   ```bash
   devbox run -- ./gradlew buildZip
   ```

2. Deploy the template. SAM asks you for the parameters.

   ```bash
   sam deploy --guided
   ```

3. Create an Athena data catalog of type Lambda. Use the `FunctionArn` output
   of the stack as its function. That ARN points at the `live` alias, because
   SnapStart applies only to published versions.

   The users or roles that run queries need `lambda:InvokeFunction` on the
   alias ARN. A grant on the ARN without `:live` is not enough.

4. Query a collection.

   ```sql
   SELECT * FROM "my_catalog"."shop"."orders_tenant" WHERE tenant = '42'
   ```

If you change a parameter later, also change `ConfigRevision`. Lambda versions
are immutable, so without a new version the `live` alias keeps the old values.

## Credentials

Store the user name and password in Secrets Manager as JSON with the keys
`username` and `password`. Refer to the secret by name in the connection
string. The connector replaces the reference with the credentials.

```text
mongodb://${my-secret}@mongo.internal:27017/?authSource=admin&compressors=zstd
```

## Multi-tenant collections

Set `GLOB_PATTERN` to the shape of your collection names. A placeholder in
double braces matches letters and digits. Separate several patterns with `;`.

| Pattern                  | Collections                  | Table              | Extra columns  |
| ------------------------ | ---------------------------- | ------------------ | -------------- |
| `orders_{{tenant}}`      | `orders_1`, `orders_42`      | `orders_tenant`    | `tenant`       |
| `events_{{shop}}_{{yr}}` | `events_acme_2026`           | `events_shop_yr`   | `shop`, `yr`   |

A filter on an extra column removes collections before they are read. For
example, `WHERE tenant = '42'` reads only `orders_42`.

## Configuration

Set these as environment variables on the Lambda function.

| Variable                        | Default | Description                                                     |
| ------------------------------- | ------- | --------------------------------------------------------------- |
| `default_mongodb`               |         | Connection string. A variable named after a catalog overrides it. |
| `spill_bucket`                  |         | S3 bucket for large results.                                    |
| `spill_prefix`                  |         | Key prefix in that bucket.                                      |
| `GLOB_PATTERN`                  |         | Patterns for multi-tenant collections.                          |
| `MAX_SPLITS`                    | `10`    | Highest number of parallel reads for one table.                 |
| `SCHEMA_INFERENCE_NUM_DOCS`     | `100`   | Documents sampled from each collection to infer columns.        |
| `MONGO_QUERY_BATCH_SIZE`        | `1000`  | Documents fetched from MongoDB in each batch.                   |
| `AZ_TAG_KEY`                    |         | Replica set tag that holds the availability zone ID.            |
| `disable_projection_and_casing` | `false` | Match Glue columns to document fields without regard to case.   |

## Native queries

Set `enable_query_passthrough` to `true` to run a MongoDB filter as it is. This
is off by default, because a filter can contain server-side JavaScript.

```sql
SELECT * FROM TABLE(my_catalog.system.query(
  DATABASE => 'shop',
  COLLECTION => 'orders_42',
  FILTER => '{total: {$gt: 100}}'))
```

## Schemas

If a Glue table with the property `mongodb-metadata-flag` exists for a table,
the connector uses its columns. If not, the connector samples documents and
widens the types that it sees: `int` and `long` become `bigint`, integers and
doubles become `double`, and types that cannot be combined become `varchar`.

## AZ-aware reads

Lambda reports the ID of its availability zone, for example `use1-az1`. If you
tag your replica set members with their zone ID and set `AZ_TAG_KEY` to the
name of that tag, the connector prefers a member in its own zone. If no member
matches, it reads from any member. These reads can go to a secondary, so the
results can be slightly stale.

Atlas tags its members with zone names such as `us-east-1a`, and zone names map
to zone IDs differently in each AWS account. Set `AZ_TAG_VALUES` to the mapping
for your account, for example `use1-az1=us-east-1a,use1-az2=us-east-1b`.

## Limitations

- The connector is tested locally against MongoDB 8, the Lambda Java 21 image
  and AWS Emulator. It is not tested against Athena itself.
- SnapStart needs Athena to call the `live` alias. That Athena accepts an alias
  ARN for a data catalog is not verified.
- A filter on a column that holds mixed types in MongoDB can miss documents,
  because MongoDB compares values by type.

## Development

```bash
devbox run -- ./gradlew check
```

The tests start MongoDB with Testcontainers, so Docker must be running.

## Credits

Based on the DocumentDB connector from
[aws-athena-query-federation](https://github.com/awslabs/aws-athena-query-federation)
(Apache-2.0), with parts attributed to Presto. Written by Mridang Agarwalla.
